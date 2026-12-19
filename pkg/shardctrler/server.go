package shardctrler

import (
	"bytes"
	"sync"
	"time"

	"raft-sharded-kv/internal/labgob"
	"raft-sharded-kv/internal/labrpc"
	"raft-sharded-kv/pkg/raft"
)

type Op struct {
	Kind            string
	ClientID, Seq   int64
	Servers         map[int][]string
	GIDs            []int
	Shard, GID, Num int
}

type history struct {
	Index   int
	Configs []Config
	Last    map[int64]int64
}
type result struct {
	id, seq int64
	config  Config
}
type ShardCtrler struct {
	mu      sync.Mutex
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	done    chan struct{}
	once    sync.Once
	store   *raft.Persister
	state   history
	wait    map[int]chan result
}

func (sc *ShardCtrler) Join(a *JoinArgs, r *JoinReply) {
	_, r.WrongLeader = sc.submit(Op{Kind: "Join", ClientID: a.ClientID, Seq: a.Seq, Servers: a.Servers})
	if !r.WrongLeader {
		r.Err = OK
	}
}
func (sc *ShardCtrler) Leave(a *LeaveArgs, r *LeaveReply) {
	_, r.WrongLeader = sc.submit(Op{Kind: "Leave", ClientID: a.ClientID, Seq: a.Seq, GIDs: a.GIDs})
	if !r.WrongLeader {
		r.Err = OK
	}
}
func (sc *ShardCtrler) Move(a *MoveArgs, r *MoveReply) {
	_, r.WrongLeader = sc.submit(Op{Kind: "Move", ClientID: a.ClientID, Seq: a.Seq, Shard: a.Shard, GID: a.GID})
	if !r.WrongLeader {
		r.Err = OK
	}
}
func (sc *ShardCtrler) Query(a *QueryArgs, r *QueryReply) {
	r.Config, r.WrongLeader = sc.submit(Op{Kind: "Query", ClientID: a.ClientID, Seq: a.Seq, Num: a.Num})
	if !r.WrongLeader {
		r.Err = OK
	}
}

// A committed log index alone does not identify an RPC after a leader change.
func (sc *ShardCtrler) submit(op Op) (config Config, wrongLeader bool) {
	sc.mu.Lock()
	idx, _, ok := sc.rf.Start(op)
	if !ok {
		sc.mu.Unlock()
		return Config{}, true
	}
	ch := make(chan result, 1)
	sc.wait[idx] = ch
	sc.mu.Unlock()
	defer func() {
		sc.mu.Lock()
		if sc.wait[idx] == ch {
			delete(sc.wait, idx)
		}
		sc.mu.Unlock()
	}()
	select {
	case r := <-ch:
		return r.config, r.id != op.ClientID || r.seq != op.Seq
	case <-sc.done:
	case <-time.After(500 * time.Millisecond):
	}
	return Config{}, true
}

func (sc *ShardCtrler) apply(m raft.ApplyMsg) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if m.SnapshotValid {
		if m.SnapshotIndex > sc.state.Index {
			sc.restore(m.Snapshot)
		}
		return
	}
	if !m.CommandValid || m.CommandIndex <= sc.state.Index {
		return
	}
	op := m.Command.(Op)
	s := &sc.state
	s.Index = m.CommandIndex
	res := result{id: op.ClientID, seq: op.Seq}
	if op.Kind == "Query" {
		i := op.Num
		if i < 0 || i >= len(s.Configs) {
			i = len(s.Configs) - 1
		}
		res.config = s.Configs[i]
	} else if op.Seq > s.Last[op.ClientID] {
		s.Configs = append(s.Configs, nextConfig(s.Configs[len(s.Configs)-1], op))
		s.Last[op.ClientID] = op.Seq
	}
	if ch := sc.wait[s.Index]; ch != nil {
		ch <- res
		delete(sc.wait, s.Index)
	}
	// Queries are logged for linearizability. Bound their storage overhead
	// without losing historical configurations needed by lagging groups.
	if sc.store.RaftStateSize() >= 32*1024 {
		var b bytes.Buffer
		if err := labgob.NewEncoder(&b).Encode(s); err != nil {
			panic(err)
		}
		sc.rf.Snapshot(s.Index, b.Bytes())
	}
}

func (sc *ShardCtrler) restore(data []byte) {
	if len(data) == 0 {
		return
	}
	var s history
	if err := labgob.NewDecoder(bytes.NewReader(data)).Decode(&s); err != nil {
		panic(err)
	}
	sc.state = s
}

func (sc *ShardCtrler) Kill()            { sc.once.Do(func() { close(sc.done); sc.rf.Kill() }) }
func (sc *ShardCtrler) Raft() *raft.Raft { return sc.rf }

func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister) *ShardCtrler {
	labgob.Register(Op{})
	sc := &ShardCtrler{
		store: persister, wait: make(map[int]chan result), done: make(chan struct{}),
		applyCh: make(chan raft.ApplyMsg),
		state:   history{Configs: []Config{{Groups: map[int][]string{}}}, Last: make(map[int64]int64)},
	}
	sc.restore(persister.ReadSnapshot())
	sc.rf = raft.Make(servers, me, persister, sc.applyCh)
	go func() {
		for {
			select {
			case <-sc.done:
				return
			case m := <-sc.applyCh:
				sc.apply(m)
			}
		}
	}()
	return sc
}
