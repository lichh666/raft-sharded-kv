package shardctrler

import (
	"raft-sharded-kv/internal/labrpc"
	"crypto/rand"
	"math/big"
	"sync"
	"time"
)

type Clerk struct {
	mu      sync.Mutex
	servers []*labrpc.ClientEnd
	id, seq int64
	leader  int
}

func MakeClerk(servers []*labrpc.ClientEnd) *Clerk {
	id, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		panic(err)
	}
	return &Clerk{servers: servers, id: id.Int64()}
}

// Serialize a client's requests so one sequence watermark is sufficient.
func (ck *Clerk) retry(stop <-chan struct{}, send func(*labrpc.ClientEnd, int64) bool) bool {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.seq++
	for {
		for i := range ck.servers {
			select {
			case <-stop:
				return false
			default:
			}
			j := (ck.leader + i) % len(ck.servers)
			if send(ck.servers[j], ck.seq) {
				ck.leader = j
				return true
			}
		}
		select {
		case <-stop:
			return false
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (ck *Clerk) Query(num int) Config {
	c, _ := ck.QueryUntil(num, nil)
	return c
}

// QueryUntil lets a stopped replica cancel a background configuration poll.
func (ck *Clerk) QueryUntil(num int, stop <-chan struct{}) (Config, bool) {
	var c Config
	ok := ck.retry(stop, func(s *labrpc.ClientEnd, seq int64) bool {
		var r QueryReply
		if !s.Call("ShardCtrler.Query", &QueryArgs{ClientID: ck.id, Seq: seq, Num: num}, &r) || r.WrongLeader {
			return false
		}
		c = r.Config
		return true
	})
	return c, ok
}

func (ck *Clerk) Join(servers map[int][]string) {
	ck.retry(nil, func(s *labrpc.ClientEnd, seq int64) bool {
		var r JoinReply
		return s.Call("ShardCtrler.Join", &JoinArgs{ClientID: ck.id, Seq: seq, Servers: servers}, &r) && !r.WrongLeader
	})
}
func (ck *Clerk) Leave(gids []int) {
	ck.retry(nil, func(s *labrpc.ClientEnd, seq int64) bool {
		var r LeaveReply
		return s.Call("ShardCtrler.Leave", &LeaveArgs{ClientID: ck.id, Seq: seq, GIDs: gids}, &r) && !r.WrongLeader
	})
}
func (ck *Clerk) Move(shard int, gid int) {
	ck.retry(nil, func(s *labrpc.ClientEnd, seq int64) bool {
		var r MoveReply
		return s.Call("ShardCtrler.Move", &MoveArgs{ClientID: ck.id, Seq: seq, Shard: shard, GID: gid}, &r) && !r.WrongLeader
	})
}
