package shardkv

import (
	"raft-sharded-kv/internal/labgob"
	"raft-sharded-kv/pkg/shardctrler"
	"bytes"
)

type phase uint8

const (
	serving    phase = iota // no outstanding handoff
	pulling                 // new owner, waiting for a frozen copy
	sending                 // old owner, reads and writes disabled
	confirming              // installed locally, waiting for remote deletion
)

type Shard struct {
	Phase  phase
	Values map[string]string
	Last   map[int64]int64 // latest applied write per sequential client
}

func freshShard() *Shard {
	return &Shard{Values: make(map[string]string), Last: make(map[int64]int64)}
}

// Never let a mutable state-machine map alias a log entry or RPC response.
func (s *Shard) clone() *Shard {
	x := freshShard()
	x.Phase = s.Phase
	for k, v := range s.Values {
		x.Values[k] = v
	}
	for c, n := range s.Last {
		x.Last[c] = n
	}
	return x
}

type database struct {
	Index             int
	Current, Previous shardctrler.Config
	Shards            map[int]*Shard
}

func (db *database) stable() bool {
	for _, s := range db.Shards {
		if s != nil && s.Phase != serving {
			return false
		}
	}
	return true
}

func (db *database) reconfigure(gid int, c shardctrler.Config) Err {
	if c.Num != db.Current.Num+1 || !db.stable() {
		return ErrNotReady
	}
	for id, to := range c.Shards {
		from := db.Current.Shards[id]
		switch {
		case from == to:
			continue
		case to == gid:
			if from == 0 {
				db.Shards[id] = freshShard()
			} else {
				db.Shards[id] = &Shard{Phase: pulling}
			}
		case from == gid:
			if to == 0 {
				delete(db.Shards, id)
			} else {
				db.Shards[id].Phase = sending
			}
		}
	}
	db.Previous, db.Current = db.Current, c
	return OK
}

func (db *database) access(gid, id int) Err {
	if db.Current.Shards[id] != gid {
		return ErrWrongGroup
	}
	s := db.Shards[id]
	if s == nil || (s.Phase != serving && s.Phase != confirming) {
		return ErrNotReady
	}
	return OK
}

func (db *database) execute(gid int, op Op) GetReply {
	id := key2shard(op.Key)
	// A new configuration may have committed after the initial RPC check.
	if err := db.access(gid, id); err != OK {
		return GetReply{Err: err}
	}
	s := db.Shards[id]
	if op.Kind == "Get" {
		v, ok := s.Values[op.Key]
		if !ok {
			return GetReply{Err: ErrNoKey}
		}
		return GetReply{Err: OK, Value: v}
	}
	if op.Seq > s.Last[op.ClientID] {
		if op.Kind == "Put" {
			s.Values[op.Key] = op.Value
		} else {
			s.Values[op.Key] += op.Value
		}
		s.Last[op.ClientID] = op.Seq
	}
	return GetReply{Err: OK}
}

type install struct {
	Batch Batch
	Data  map[int]Shard
}
type remove struct{ Batch Batch }
type finish struct{ Batch Batch }
type barrier struct{}

// Version and phase checks make duplicated or delayed handoffs harmless.
func (db *database) transition(cmd interface{}) Err {
	switch x := cmd.(type) {
	case install:
		if x.Batch.Num != db.Current.Num {
			return ErrNotReady
		}
		for _, id := range x.Batch.IDs {
			s := db.Shards[id]
			data, ok := x.Data[id]
			if ok && s != nil && s.Phase == pulling {
				db.Shards[id] = data.clone()
				db.Shards[id].Phase = confirming
			}
		}
	case remove:
		b := x.Batch
		if db.Current.Num < b.Num {
			return ErrNotReady
		}
		if db.Current.Num > b.Num {
			return OK
		}
		for _, id := range b.IDs {
			if db.Current.Shards[id] != b.Dest {
				return ErrWrongGroup
			}
			if s := db.Shards[id]; s != nil && s.Phase == sending {
				delete(db.Shards, id)
			}
		}
	case finish:
		if x.Batch.Num != db.Current.Num {
			return ErrNotReady
		}
		for _, id := range x.Batch.IDs {
			if s := db.Shards[id]; s != nil && s.Phase == confirming {
				s.Phase = serving
			}
		}
	}
	return OK
}

func (db *database) snapshot() []byte {
	var buf bytes.Buffer
	if err := labgob.NewEncoder(&buf).Encode(db); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (db *database) restore(data []byte) {
	if len(data) == 0 {
		return
	}
	var next database
	if err := labgob.NewDecoder(bytes.NewReader(data)).Decode(&next); err != nil {
		panic(err)
	}
	*db = next
}
