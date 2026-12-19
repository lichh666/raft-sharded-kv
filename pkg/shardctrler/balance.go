package shardctrler

import "sort"

// Groups with the largest current loads get the extra slots. This maximizes
// the number of retained shards. Break all ties by GID, never by map order.
func rebalance(c *Config) {
	if len(c.Groups) == 0 {
		c.Shards = [NShards]int{}
		return
	}
	ids := make([]int, 0, len(c.Groups))
	load := make(map[int]int)
	for gid := range c.Groups {
		ids = append(ids, gid)
	}
	for _, gid := range c.Shards {
		load[gid]++
	}
	sort.Slice(ids, func(i, j int) bool {
		a, b := ids[i], ids[j]
		if load[a] != load[b] {
			return load[a] > load[b]
		}
		return a < b
	})
	quota := make(map[int]int)
	for i, gid := range ids {
		quota[gid] = NShards / len(ids)
		if i < NShards%len(ids) {
			quota[gid]++
		}
	}
	var free []int
	for shard, gid := range c.Shards {
		if quota[gid] > 0 {
			quota[gid]--
		} else {
			free = append(free, shard)
		}
	}
	for _, gid := range ids {
		for ; quota[gid] > 0; quota[gid]-- {
			c.Shards[free[0]] = gid
			free = free[1:]
		}
	}
}

// Each config owns its map. Published server lists remain immutable.
func nextConfig(prev Config, op Op) Config {
	c := Config{Num: prev.Num + 1, Shards: prev.Shards, Groups: make(map[int][]string)}
	for g, list := range prev.Groups {
		c.Groups[g] = list
	}
	switch op.Kind {
	case "Join":
		for g, list := range op.Servers {
			if g != 0 {
				c.Groups[g] = append([]string(nil), list...)
			}
		}
		rebalance(&c)
	case "Leave":
		for _, g := range op.GIDs {
			delete(c.Groups, g)
		}
		rebalance(&c)
	case "Move":
		if _, ok := c.Groups[op.GID]; ok && op.Shard >= 0 && op.Shard < NShards {
			c.Shards[op.Shard] = op.GID
		}
	}
	return c
}
