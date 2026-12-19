//go:build lab4extra
// +build lab4extra

package shardctrler

import (
	"math/rand"
	"testing"
)

// Independent oracle: enumerate every possible choice of groups receiving
// one extra shard. Count how many old assignments each choice can keep.
func TestExtraBalance(t *testing.T) {
	rng := rand.New(rand.NewSource(824))
	for trial := 0; trial < 1000; trial++ {
		n := 1 + rng.Intn(12)
		c := Config{Groups: map[int][]string{}}
		for g := 1; g <= n; g++ {
			c.Groups[g] = []string{"x"}
		}
		old := make([]int, n+3)
		for i := range c.Shards {
			g := rng.Intn(n + 3)
			old[g]++
			c.Shards[i] = g
		}
		before := c.Shards
		rebalance(&c)
		counts := make([]int, n+1)
		kept := 0
		for i, g := range c.Shards {
			if g < 1 || g > n {
				t.Fatal("unowned shard")
			}
			counts[g]++
			if before[i] == g {
				kept++
			}
		}
		for _, count := range counts[1:] {
			if count < NShards/n || count > (NShards+n-1)/n {
				t.Fatalf("imbalanced %v", counts)
			}
		}
		best := 0
		for mask := 0; mask < 1<<n; mask++ {
			total, same := 0, 0
			for g := 1; g <= n; g++ {
				cap := NShards/n + ((mask >> (g - 1)) & 1)
				total += cap
				if old[g] < cap {
					same += old[g]
				} else {
					same += cap
				}
			}
			if total == NShards && same > best {
				best = same
			}
		}
		if kept != best {
			t.Fatalf("trial %d: retained %d of %d", trial, kept, best)
		}
		again := Config{Groups: map[int][]string{}, Shards: before}
		for g := n; g >= 1; g-- {
			again.Groups[g] = []string{"x"}
		}
		rebalance(&again)
		if again.Shards != c.Shards {
			t.Fatal("nondeterministic placement")
		}
	}
	t.Log("1000 configurations, 1-12 groups, seed 824: balanced, deterministic, minimal moves")
}
