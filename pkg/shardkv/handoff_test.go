//go:build lab4trace
// +build lab4trace

package shardkv

import (
	"fmt"
	"testing"
	"time"

	"raft-sharded-kv/pkg/shardctrler"
)

// Observe every replica after each transition, without changing the service
// or replacing any RPC. A dot denotes an absent shard, '-' an offline group.
func TestHandoffTrace(t *testing.T) {
	cfg := make_config(t, 3, false, 1000)
	defer cfg.cleanup()
	ck := cfg.makeClient()
	key := func(i int) string { return string(rune('d' + i)) }
	var want [shardctrler.NShards]string
	readState := func(kv *ShardKV) (int, string) {
		kv.mu.Lock()
		defer kv.mu.Unlock()
		var state string
		for i := range want {
			if s := kv.db.Shards[i]; s != nil {
				state += string("SPOC"[s.Phase])
			} else {
				state += "."
			}
		}
		return kv.db.Current.Num, state
	}
	observe := func(stage string, version int, expected [3]string) {
		t.Helper()
		until := time.Now().Add(8 * time.Second)
		for {
			ready := true
			var details string
			for g, goal := range expected {
				for j, kv := range cfg.groups[g].servers {
					if kv == nil {
						if goal != "-" {
							t.Fatalf("missing replica %d/%d", g, j)
						}
						continue
					}
					v, state := readState(kv)
					if v != version || state != goal {
						ready = false
						details = fmt.Sprintf("group=%d server=%d v=%d state=%s", g+100, j, v, state)
					}
				}
			}
			if ready {
				break
			}
			if time.Now().After(until) {
				t.Fatalf("%s failed to converge: %s", stage, details)
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Logf("%s v%d G100=%s G101=%s G102=%s (all online replicas checked)", stage, version, expected[0], expected[1], expected[2])
	}
	cfg.joinm([]int{0, 1})
	for i := range want {
		want[i] = fmt.Sprintf("v%d", i)
		ck.Put(key(i), want[i])
	}
	observe("initial", 1, [3]string{"SSSSS.....", ".....SSSSS", ".........."})
	cfg.join(2)
	observe("balanced", 2, [3]string{"SSSS......", ".....SSS..", "....S...SS"})
	cfg.ShutdownGroup(0)
	cfg.leavem([]int{0, 2})
	observe("partial", 3, [3]string{"-", "PPPPSSSSSS", ".........."})
	for i := 4; i < 10; i++ {
		check(t, ck, key(i), want[i])
		ck.Append(key(i), "+")
		want[i] += "+"
		check(t, ck, key(i), want[i])
	}
	t.Log("G100 offline: Get/Append/Get passed on shards 4-9 (18 operations)")
	// A read for shard 0 must not return an invented value while its old
	// owner is down. Check the same pending call after the old owner restarts.
	blocked := cfg.makeClient()
	result := make(chan string, 1)
	go func() { result <- blocked.Get(key(0)) }()
	select {
	case v := <-result:
		t.Fatalf("premature read %q", v)
	case <-time.After(250 * time.Millisecond):
		t.Log("shard 0 read pending after 250 ms")
	}
	cfg.StartGroup(0)
	select {
	case v := <-result:
		if v != want[0] {
			t.Fatalf("recovered %q", v)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("blocked read did not recover")
	}
	observe("recovered", 3, [3]string{"..........", "SSSSSSSSSS", ".........."})
	for i, v := range want {
		check(t, ck, key(i), v)
	}
	t.Logf("all keys verified: %v", want)
}
