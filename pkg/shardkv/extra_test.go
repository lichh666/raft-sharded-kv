//go:build lab4extra
// +build lab4extra

package shardkv

import (
	"raft-sharded-kv/pkg/shardctrler"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Simulate a lost Append response, restart during migration, then deliver
// a duplicate install and delayed garbage collection after the shard returns.
func TestExtraReplay(t *testing.T) {
	key := "b"
	id := key2shard(key)
	old := database{Shards: make(map[int]*Shard)}
	newOwner := database{Shards: make(map[int]*Shard)}
	config := func(num, gid int) {
		c := shardctrler.Config{Num: num}
		c.Shards[id] = gid
		if old.reconfigure(1, c) != OK || newOwner.reconfigure(2, c) != OK {
			t.Fatal("configuration blocked")
		}
	}
	config(1, 1)
	write := Op{Kind: "Append", Key: key, Value: "x", ClientID: 39, Seq: 1}
	if old.execute(1, write).Err != OK {
		t.Fatal("initial write failed")
	}
	config(2, 2)
	if old.execute(1, write).Err != ErrWrongGroup || newOwner.execute(2, write).Err != ErrNotReady {
		t.Fatal("handoff not fenced")
	}
	b := Batch{Num: 2, Dest: 2, IDs: []int{id}}
	copy1 := install{Batch: b, Data: map[int]Shard{id: *old.Shards[id].clone()}}
	newOwner.transition(copy1)
	newOwner.restore(newOwner.snapshot())
	if newOwner.execute(2, write).Err != OK {
		t.Fatal("retry failed")
	}
	if v := newOwner.Shards[id].Values[key]; v != "x" {
		t.Fatalf("duplicate append: %q", v)
	}
	write.Seq, write.Value = 2, "y"
	newOwner.execute(2, write)
	newOwner.transition(copy1)
	if newOwner.Shards[id].Values[key] != "xy" {
		t.Fatal("late install lost a write")
	}
	old.transition(remove{b})
	old.transition(remove{b})
	newOwner.transition(finish{b})
	config(3, 1)
	back := Batch{Num: 3, Dest: 1, IDs: []int{id}}
	old.transition(install{Batch: back, Data: map[int]Shard{id: *newOwner.Shards[id].clone()}})
	old.transition(remove{b})
	if old.Shards[id] == nil || old.Shards[id].Values[key] != "xy" {
		t.Fatal("stale delete removed new data")
	}
	t.Log("lost reply, snapshot, replay, return migration and delayed delete: final value xy")
}

// Keep the old leader reachable by the client, but isolate it from both peers.
func TestExtraPartition(t *testing.T) {
	cfg := make_config(t, 3, false, 1000)
	defer cfg.cleanup()
	cfg.join(0)
	ck := cfg.makeClient()
	ck.Put("key", "base")
	group := cfg.groups[0]
	leader := -1
	for i, kv := range group.servers {
		if _, yes := kv.rf.GetState(); yes {
			leader = i
			break
		}
	}
	if leader < 0 {
		t.Fatal("no leader after write")
	}
	connect := func(on bool) {
		for j := range group.servers {
			if j != leader {
				cfg.net.Enable(group.endnames[leader][j], on)
				cfg.net.Enable(group.endnames[j][leader], on)
			}
		}
	}
	connect(false)
	start := time.Now()
	done := make(chan struct{})
	go func() { ck.Append("key", "+majority"); close(done) }()
	select {
	case <-done:
		t.Logf("append completed with isolated leader %d in %v", leader, time.Since(start))
	case <-time.After(5 * time.Second):
		connect(true)
		t.Fatal("majority did not make progress")
	}
	check(t, ck, "key", "base+majority")
	connect(true)
	ck.Append("key", "+healed")
	check(t, ck, "key", "base+majority+healed")
	t.Log("verified base+majority+healed")
}

// The timed interval excludes group startup, warm-up and final verification.
func TestThroughput(t *testing.T) {
	cfg := make_config(t, 3, false, 4096)
	defer cfg.cleanup()
	cfg.joinm([]int{0, 1, 2})
	const clients, writes = 10, 100
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for i := 0; i < clients; i++ {
		ck, key := cfg.makeClient(), strconv.Itoa(i)
		ck.Put(key, "")
		wg.Add(1)
		go func(ck *Clerk, k string) {
			defer wg.Done()
			<-gate
			for n := 0; n < writes; n++ {
				ck.Append(k, "x")
			}
		}(ck, key)
	}
	start := time.Now()
	close(gate)
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	reader := cfg.makeClient()
	for i := 0; i < clients; i++ {
		check(t, reader, strconv.Itoa(i), strings.Repeat("x", writes))
	}
	t.Logf("clients=%d writes=%d elapsed=%.6fs throughput=%.1f ops/s", clients, clients*writes, elapsed, clients*writes/elapsed)
}
