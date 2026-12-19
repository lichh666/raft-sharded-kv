package shardkv

import (
	"raft-sharded-kv/internal/labgob"
	"raft-sharded-kv/internal/labrpc"
	"raft-sharded-kv/pkg/raft"
	"raft-sharded-kv/pkg/shardctrler"
	"sync"
	"time"
)

type Op struct {
	Kind, Key, Value string
	ClientID, Seq    int64
}
type ShardKV struct {
	mu                sync.Mutex
	rf                *raft.Raft
	store             *raft.Persister
	applyCh           chan raft.ApplyMsg
	makeEnd           func(string) *labrpc.ClientEnd
	controller        *shardctrler.Clerk
	gid, maxraftstate int
	db                database
	wait              map[int]chan GetReply
	done              chan struct{}
	once              sync.Once
	wake              chan struct{}
}

func (kv *ShardKV) Get(a *GetArgs, r *GetReply) {
	*r = kv.clientOp(Op{Kind: "Get", Key: a.Key, ClientID: a.ClientID, Seq: a.Seq})
}
func (kv *ShardKV) PutAppend(a *PutAppendArgs, r *PutAppendReply) {
	r.Err = kv.clientOp(Op{Kind: a.Op, Key: a.Key, Value: a.Value, ClientID: a.ClientID, Seq: a.Seq}).Err
}

func (kv *ShardKV) clientOp(op Op) GetReply {
	if _, ok := kv.rf.GetState(); !ok {
		return GetReply{Err: ErrWrongLeader}
	}
	kv.mu.Lock()
	err := kv.db.access(kv.gid, key2shard(op.Key))
	kv.mu.Unlock()
	if err != OK {
		return GetReply{Err: err}
	}
	return kv.submit(op)
}

// Install the waiter under the same lock as the applier. A result is valid
// only if this replica is still leader in the term that assigned the index.
func (kv *ShardKV) submit(cmd interface{}) GetReply {
	fail := GetReply{Err: ErrWrongLeader}
	kv.mu.Lock()
	idx, term, ok := kv.rf.Start(cmd)
	if !ok {
		kv.mu.Unlock()
		return fail
	}
	ch := make(chan GetReply, 1)
	kv.wait[idx] = ch
	kv.mu.Unlock()
	defer func() {
		kv.mu.Lock()
		if kv.wait[idx] == ch {
			delete(kv.wait, idx)
		}
		kv.mu.Unlock()
	}()
	select {
	case r := <-ch:
		if t, leader := kv.rf.GetState(); leader && t == term {
			return r
		}
	case <-kv.done:
	case <-time.After(500 * time.Millisecond):
	}
	return fail
}

func (kv *ShardKV) signal() {
	select {
	case kv.wake <- struct{}{}:
	default:
	}
}

func (kv *ShardKV) apply(m raft.ApplyMsg) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if m.SnapshotValid {
		if m.SnapshotIndex > kv.db.Index {
			kv.db.restore(m.Snapshot)
			for idx, ch := range kv.wait {
				if idx <= m.SnapshotIndex {
					ch <- GetReply{Err: ErrWrongLeader}
					delete(kv.wait, idx)
				}
			}
			kv.signal()
		}
		return
	}
	if !m.CommandValid || m.CommandIndex <= kv.db.Index {
		return
	}
	kv.db.Index = m.CommandIndex
	var r GetReply
	switch cmd := m.Command.(type) {
	case Op:
		r = kv.db.execute(kv.gid, cmd)
	case shardctrler.Config:
		r.Err = kv.db.reconfigure(kv.gid, cmd)
		kv.signal()
	case barrier:
		r.Err = OK
	default:
		r.Err = kv.db.transition(cmd)
		kv.signal()
	}
	if ch := kv.wait[m.CommandIndex]; ch != nil {
		ch <- r
		delete(kv.wait, m.CommandIndex)
	}
	if kv.maxraftstate >= 0 && kv.store.RaftStateSize() >= kv.maxraftstate {
		kv.rf.Snapshot(m.CommandIndex, kv.db.snapshot())
	}
}

func (kv *ShardKV) Kill() { kv.once.Do(func() { close(kv.done); kv.rf.Kill() }) }

func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int, gid int, ctrlers []*labrpc.ClientEnd, make_end func(string) *labrpc.ClientEnd) *ShardKV {
	labgob.Register(Op{})
	labgob.Register(shardctrler.Config{})
	labgob.Register(install{})
	labgob.Register(remove{})
	labgob.Register(finish{})
	labgob.Register(barrier{})
	kv := &ShardKV{
		gid: gid, store: persister, maxraftstate: maxraftstate,
		applyCh: make(chan raft.ApplyMsg), done: make(chan struct{}), wake: make(chan struct{}, 1),
		wait: make(map[int]chan GetReply), makeEnd: make_end, controller: shardctrler.MakeClerk(ctrlers),
	}
	kv.db.Shards = make(map[int]*Shard)
	kv.db.restore(persister.ReadSnapshot())
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)
	go func() {
		for {
			select {
			case <-kv.done:
				return
			case m := <-kv.applyCh:
				kv.apply(m)
			}
		}
	}()
	go kv.monitor()
	return kv
}
