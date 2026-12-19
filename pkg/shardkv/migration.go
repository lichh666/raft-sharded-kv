package shardkv

import (
	"raft-sharded-kv/internal/labrpc"
	"time"
)

// The old owner may only export data after its Raft group has applied
// the loss of ownership. A frozen copy cannot be changed by later writes.
func (kv *ShardKV) Fetch(b *Batch, r *FetchReply) {
	if _, leader := kv.rf.GetState(); !leader {
		r.Err = ErrWrongLeader
		return
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	r.Err = ErrNotReady
	if kv.db.Current.Num != b.Num {
		return
	}
	r.Data = make(map[int]Shard)
	for _, id := range b.IDs {
		s := kv.db.Shards[id]
		if s == nil || s.Phase != sending || kv.db.Current.Shards[id] != b.Dest {
			return
		}
		r.Data[id] = *s.clone()
	}
	r.Err = OK
}

func (kv *ShardKV) Delete(b *Batch, r *DeleteReply) {
	if _, leader := kv.rf.GetState(); !leader {
		r.Err = ErrWrongLeader
		return
	}
	kv.mu.Lock()
	num := kv.db.Current.Num
	kv.mu.Unlock()
	switch {
	case num < b.Num:
		r.Err = ErrNotReady
	case num > b.Num:
		r.Err = OK // cannot advance before all old copies are deleted
	default:
		r.Err = kv.submit(remove{Batch: *b}).Err
	}
}

type task struct {
	source int
	phase  phase
}

// Copy only metadata under the lock. A slow or failed source must not block
// RPCs to any other source or client requests for already installed shards.
func (kv *ShardKV) plan() (int, bool, map[task]Batch, map[int][]string) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	db := &kv.db
	jobs := make(map[task]Batch)
	for id, s := range db.Shards {
		if s.Phase != pulling && s.Phase != confirming {
			continue
		}
		key := task{db.Previous.Shards[id], s.Phase}
		b := jobs[key]
		b.Num, b.Dest = db.Current.Num, kv.gid
		b.IDs = append(b.IDs, id)
		jobs[key] = b
	}
	return db.Current.Num + 1, db.stable(), jobs, db.Previous.Groups
}

func (kv *ShardKV) transfer(job task, b Batch, peers []*labrpc.ClientEnd) {
	for _, srv := range peers {
		if _, leader := kv.rf.GetState(); !leader {
			return
		}
		if job.phase == pulling {
			var r FetchReply
			if srv.Call("ShardKV.Fetch", &b, &r) && r.Err == OK {
				kv.submit(install{Batch: b, Data: r.Data})
				return
			}
		} else {
			var r DeleteReply
			if srv.Call("ShardKV.Delete", &b, &r) && r.Err == OK {
				kv.submit(finish{Batch: b})
				return
			}
		}
	}
}

func (kv *ShardKV) monitor() {
	tick := time.NewTicker(45 * time.Millisecond)
	defer tick.Stop()
	active := make(map[task]bool)
	completed := make(chan task)
	ends := make(map[string]*labrpc.ClientEnd)
	lastTerm := -1
	for {
		select {
		case <-kv.done:
			return
		case key := <-completed:
			delete(active, key)
			continue
		case <-tick.C:
		case <-kv.wake:
		}
		term, leader := kv.rf.GetState()
		if !leader {
			continue
		}
		// Commit a current-term entry even on idle groups after a full restart.
		if term != lastTerm {
			if kv.submit(barrier{}).Err != OK {
				continue
			}
			lastTerm = term
		}
		next, stable, jobs, groups := kv.plan()
		if stable {
			if c, ok := kv.controller.QueryUntil(next, kv.done); ok && c.Num == next {
				kv.submit(c)
			}
			continue
		}
		for key, b := range jobs {
			if active[key] {
				continue
			}
			var peers []*labrpc.ClientEnd
			for _, name := range groups[key.source] {
				if ends[name] == nil {
					ends[name] = kv.makeEnd(name)
				}
				peers = append(peers, ends[name])
			}
			active[key] = true
			go func(k task, b Batch, p []*labrpc.ClientEnd) {
				kv.transfer(k, b, p)
				select {
				case completed <- k:
				case <-kv.done:
				}
			}(key, b, peers)
		}
	}
}
