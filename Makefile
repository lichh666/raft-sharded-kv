.PHONY: test test-mr test-raft test-kv test-shard test-race bench handoff clean

test: test-mr test-shard

test-mr:
	go test -count=1 -v ./pkg/mr

test-raft:
	go test -count=1 -v -timeout=360s ./pkg/raft

test-kv:
	go test -count=1 -v -timeout=240s ./pkg/kvraft

test-shard:
	go test -count=1 -v ./pkg/shardctrler
	go test -count=1 -v -timeout=240s ./pkg/shardkv

test-extra:
	go test -tags lab4extra -count=1 -v -run '^TestExtra' ./pkg/shardctrler ./pkg/shardkv

test-race:
	go test -race -count=1 -v -timeout=300s ./pkg/shardctrler ./pkg/shardkv

bench:
	go test -tags lab4extra -count=1 -v -run '^TestThroughput$$' ./pkg/shardkv

handoff:
	go test -tags lab4trace -count=1 -v -timeout=60s -run '^TestHandoffTrace$$' ./pkg/shardkv

clean:
	go clean -testcache
