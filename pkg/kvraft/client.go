package kvraft

import (
	"crypto/rand"
	"math/big"
	"time"

	"raft-sharded-kv/internal/labrpc"
)

type Clerk struct {
	servers  []*labrpc.ClientEnd
	clientId int64
	seq      int64
	leader   int
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	x := bigx.Int64()
	return x
}

func MakeClerk(servers []*labrpc.ClientEnd) *Clerk {
	ck := new(Clerk)
	ck.servers = servers
	ck.clientId = nrand()
	ck.seq = 0
	ck.leader = 0
	return ck
}

// fetch the current value for a key.
// returns "" if the key does not exist.
// keeps trying forever in the face of all other errors.
func (ck *Clerk) Get(key string) string {
	ck.seq++
	args := GetArgs{
		Key:      key,
		ClientId: ck.clientId,
		Seq:      ck.seq,
	}
	start := ck.leader
	for {
		var reply GetReply
		if ck.servers[ck.leader].Call("KVServer.Get", &args, &reply) {
			if reply.Err == OK {
				return reply.Value
			}
			if reply.Err == ErrNoKey {
				return ""
			}
		}
		ck.leader = (ck.leader + 1) % len(ck.servers)
		if ck.leader == start {
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// shared by Put and Append.
func (ck *Clerk) PutAppend(key string, value string, op string) {
	ck.seq++
	args := PutAppendArgs{
		Key:      key,
		Value:    value,
		Op:       op,
		ClientId: ck.clientId,
		Seq:      ck.seq,
	}
	start := ck.leader
	for {
		var reply PutAppendReply
		if ck.servers[ck.leader].Call("KVServer.PutAppend", &args, &reply) {
			if reply.Err == OK {
				return
			}
		}
		ck.leader = (ck.leader + 1) % len(ck.servers)
		if ck.leader == start {
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func (ck *Clerk) Put(key string, value string) {
	ck.PutAppend(key, value, "Put")
}

func (ck *Clerk) Append(key string, value string) {
	ck.PutAppend(key, value, "Append")
}
