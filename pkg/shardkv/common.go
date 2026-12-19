package shardkv

const (
	OK             = "OK"
	ErrNoKey       = "ErrNoKey"
	ErrWrongGroup  = "ErrWrongGroup"
	ErrWrongLeader = "ErrWrongLeader"
	ErrNotReady    = "ErrNotReady"
)

type Err string

type PutAppendArgs struct {
	Key, Value, Op string
	ClientID, Seq  int64
}
type PutAppendReply struct{ Err Err }
type GetArgs struct {
	Key           string
	ClientID, Seq int64
}
type GetReply struct {
	Err   Err
	Value string
}

// One batch contains only shards with the same source and destination.
type Batch struct {
	Num, Dest int
	IDs       []int
}
type FetchReply struct {
	Err  Err
	Data map[int]Shard
}
type DeleteReply struct{ Err Err }
