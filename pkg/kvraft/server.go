package kvraft

import (
	"bytes"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"raft-sharded-kv/internal/labgob"
	"raft-sharded-kv/internal/labrpc"
	"raft-sharded-kv/pkg/raft"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type Op struct {
	Kind     string // "Get", "Put", or "Append"
	Key      string
	Value    string
	ClientId int64
	Seq      int64
}

type applyResult struct {
	err   Err
	value string
}

type opWaiter struct {
	clientId int64
	seq      int64
	ch       chan applyResult
}

type KVServer struct {
	mu        sync.Mutex
	me        int
	rf        *raft.Raft
	persister *raft.Persister
	applyCh   chan raft.ApplyMsg
	dead      int32 // set by Kill()
	done      chan struct{}

	maxraftstate int // snapshot if log grows this big

	db          map[string]string
	lastSeq     map[int64]int64
	lastApplied int
	waiters     map[int]opWaiter
}

func (kv *KVServer) submit(op Op) applyResult {
	kv.mu.Lock()
	if kv.killed() {
		kv.mu.Unlock()
		return applyResult{err: ErrWrongLeader}
	}
	// Fast path: write already applied by an earlier attempt.
	if op.Kind != "Get" && op.Seq <= kv.lastSeq[op.ClientId] {
		_, isLeader := kv.rf.GetState()
		kv.mu.Unlock()
		if isLeader {
			return applyResult{err: OK}
		}
		return applyResult{err: ErrWrongLeader}
	}

	index, term, isLeader := kv.rf.Start(op)
	if !isLeader {
		kv.mu.Unlock()
		return applyResult{err: ErrWrongLeader}
	}

	ch := make(chan applyResult, 1)
	if prev, ok := kv.waiters[index]; ok {
		prev.ch <- applyResult{err: ErrWrongLeader}
	}
	kv.waiters[index] = opWaiter{
		clientId: op.ClientId,
		seq:      op.Seq,
		ch:       ch,
	}
	kv.mu.Unlock()

	defer func() {
		kv.mu.Lock()
		if w, ok := kv.waiters[index]; ok && w.ch == ch {
			delete(kv.waiters, index)
		}
		kv.mu.Unlock()
	}()

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case res := <-ch:
			return res
		case <-kv.done:
			return applyResult{err: ErrWrongLeader}
		case <-ticker.C:
			curTerm, stillLeader := kv.rf.GetState()
			if !stillLeader || curTerm != term {
				return applyResult{err: ErrWrongLeader}
			}
		}
	}
}

func (kv *KVServer) Get(args *GetArgs, reply *GetReply) {
	res := kv.submit(Op{
		Kind:     "Get",
		Key:      args.Key,
		ClientId: args.ClientId,
		Seq:      args.Seq,
	})
	reply.Err = res.err
	reply.Value = res.value
}

func (kv *KVServer) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	res := kv.submit(Op{
		Kind:     args.Op,
		Key:      args.Key,
		Value:    args.Value,
		ClientId: args.ClientId,
		Seq:      args.Seq,
	})
	reply.Err = res.err
}

func (kv *KVServer) encodeSnapshot() []byte {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	if e.Encode(kv.lastApplied) != nil ||
		e.Encode(kv.db) != nil ||
		e.Encode(kv.lastSeq) != nil {
		return nil
	}
	return w.Bytes()
}

func (kv *KVServer) readSnapshot(data []byte) {
	if len(data) < 1 {
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var lastApplied int
	var db map[string]string
	var lastSeq map[int64]int64
	if d.Decode(&lastApplied) != nil ||
		d.Decode(&db) != nil ||
		d.Decode(&lastSeq) != nil {
		return
	}
	kv.lastApplied = lastApplied
	if db != nil {
		kv.db = db
	} else {
		kv.db = make(map[string]string)
	}
	if lastSeq != nil {
		kv.lastSeq = lastSeq
	} else {
		kv.lastSeq = make(map[int64]int64)
	}
}

func (kv *KVServer) applier() {
	for {
		select {
		case <-kv.done:
			return
		case msg, ok := <-kv.applyCh:
			if !ok {
				return
			}
			kv.mu.Lock()
			if msg.CommandValid {
				if msg.CommandIndex <= kv.lastApplied {
					kv.mu.Unlock()
					continue
				}
				kv.lastApplied = msg.CommandIndex
				op := msg.Command.(Op)
				res := applyResult{err: OK}
				switch op.Kind {
				case "Put":
					if op.Seq > kv.lastSeq[op.ClientId] {
						kv.db[op.Key] = op.Value
						kv.lastSeq[op.ClientId] = op.Seq
					}
				case "Append":
					if op.Seq > kv.lastSeq[op.ClientId] {
						kv.db[op.Key] += op.Value
						kv.lastSeq[op.ClientId] = op.Seq
					}
				case "Get":
					if val, exists := kv.db[op.Key]; exists {
						res.value = val
					} else {
						res.err = ErrNoKey
					}
				}
				if w, exists := kv.waiters[msg.CommandIndex]; exists {
					if w.clientId == op.ClientId && w.seq == op.Seq {
						w.ch <- res
					} else {
						w.ch <- applyResult{err: ErrWrongLeader}
					}
					delete(kv.waiters, msg.CommandIndex)
				}
				if kv.maxraftstate != -1 && kv.persister.RaftStateSize() >= kv.maxraftstate {
					if snap := kv.encodeSnapshot(); snap != nil {
						kv.rf.Snapshot(msg.CommandIndex, snap)
					}
				}
			} else if msg.SnapshotValid {
				if msg.SnapshotIndex > kv.lastApplied {
					kv.readSnapshot(msg.Snapshot)
					if msg.SnapshotIndex > kv.lastApplied {
						kv.lastApplied = msg.SnapshotIndex
					}
					for idx, w := range kv.waiters {
						if idx <= msg.SnapshotIndex {
							w.ch <- applyResult{err: ErrWrongLeader}
							delete(kv.waiters, idx)
						}
					}
				}
			}
			kv.mu.Unlock()
		}
	}
}

func (kv *KVServer) Kill() {
	if atomic.CompareAndSwapInt32(&kv.dead, 0, 1) {
		close(kv.done)
		kv.rf.Kill()
	}
}

func (kv *KVServer) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
// me is the index of the current server in servers[].
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// the k/v server should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
// StartKVServer() must return quickly, so it should start goroutines
// for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int) *KVServer {
	labgob.Register(Op{})

	kv := new(KVServer)
	kv.me = me
	kv.persister = persister
	kv.maxraftstate = maxraftstate
	kv.done = make(chan struct{})
	kv.db = make(map[string]string)
	kv.lastSeq = make(map[int64]int64)
	kv.waiters = make(map[int]opWaiter)

	kv.readSnapshot(persister.ReadSnapshot())

	kv.applyCh = make(chan raft.ApplyMsg)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)

	go kv.applier()

	return kv
}
