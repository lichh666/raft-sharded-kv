package shardkv

//
// client code to talk to a sharded key/value service.
//
// the client first talks to the shardctrler to find out
// the assignment of shards (keys) to groups, and then
// talks to the group that holds the key's shard.
//

import "raft-sharded-kv/internal/labrpc"
import "crypto/rand"
import "math/big"
import "raft-sharded-kv/pkg/shardctrler"
import "time"
import "sync"

// which shard is a key in?
// please use this function,
// and please do not change it.
func key2shard(key string) int {
	shard := 0
	if len(key) > 0 {
		shard = int(key[0])
	}
	shard %= shardctrler.NShards
	return shard
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	x := bigx.Int64()
	return x
}

type Clerk struct {
	mu      sync.Mutex
	sm      *shardctrler.Clerk
	config  shardctrler.Config
	makeEnd func(string) *labrpc.ClientEnd
	ends    map[string]*labrpc.ClientEnd
	leaders map[int]int
	id, seq int64
}

func MakeClerk(ctrlers []*labrpc.ClientEnd, make_end func(string) *labrpc.ClientEnd) *Clerk {
	return &Clerk{sm: shardctrler.MakeClerk(ctrlers), makeEnd: make_end, id: nrand(),
		ends: make(map[string]*labrpc.ClientEnd), leaders: make(map[int]int)}
}

func (ck *Clerk) Get(key string) string           { return ck.request("Get", key, "") }
func (ck *Clerk) PutAppend(key, value, op string) { ck.request(op, key, value) }
func (ck *Clerk) Put(key, value string)           { ck.PutAppend(key, value, "Put") }
func (ck *Clerk) Append(key, value string)        { ck.PutAppend(key, value, "Append") }

func (ck *Clerk) request(kind, key, value string) string {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.seq++
	shard := key2shard(key)
	for {
		gid := ck.config.Shards[shard]
		servers := ck.config.Groups[gid]
		for i := range servers {
			j := (ck.leaders[gid] + i) % len(servers)
			name := servers[j]
			if ck.ends[name] == nil {
				ck.ends[name] = ck.makeEnd(name)
			}
			srv := ck.ends[name]
			var ok bool
			var r GetReply
			if kind == "Get" {
				ok = srv.Call("ShardKV.Get", &GetArgs{Key: key, ClientID: ck.id, Seq: ck.seq}, &r)
			} else {
				var w PutAppendReply
				ok = srv.Call("ShardKV.PutAppend", &PutAppendArgs{Key: key, Value: value, Op: kind, ClientID: ck.id, Seq: ck.seq}, &w)
				r.Err = w.Err
			}
			if !ok {
				continue
			}
			if r.Err == OK || r.Err == ErrNoKey {
				ck.leaders[gid] = j
				return r.Value
			}
			if r.Err == ErrWrongGroup || r.Err == ErrNotReady {
				break
			}
		}
		if ck.config.Num != 0 || gid != 0 {
			time.Sleep(15 * time.Millisecond)
		}
		ck.config = ck.sm.Query(-1)
		if len(ck.config.Groups) == 0 {
			time.Sleep(30 * time.Millisecond)
		}
	}
}
