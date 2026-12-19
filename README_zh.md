# Raft-Sharded-KV：基于 Raft 的高可用分片式线性一致分布式键值存储系统（Go）

<p align="center">
  <a href="./README.md">English</a> | <b>简体中文</b>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.22+-00ADD8?logo=go&logoColor=white" alt="Go" />
  <img src="https://img.shields.io/badge/Consensus-Raft-2563EB" alt="Raft" />
  <img src="https://img.shields.io/badge/Race%20Detector-0%20Races-16A34A" alt="Race Free" />
  <img src="https://img.shields.io/badge/License-MIT-blue" alt="License" />
</p>

使用 Go 从零构建的容错、强一致（线性一致）、**支持在线动态扩缩容与分片迁移的分布式 KV 存储系统**。仓库完整覆盖分布式系统四层核心引擎：**Raft 共识层（含日志快照）**、**单组线性一致 KV（`kvraft`）**、**高可用分片配置中心（`shardctrler`）**、**多组动态分片存储集群（`shardkv`）** 以及 **容错 MapReduce 引擎（`mr`）**。

---

## 系统架构

![Raft-Sharded-KV 系统架构图](./assets/architecture.png)

### 核心设计与亮点

1. **Raft 共识引擎（`pkg/raft`）**
   - 完整实现 Leader 选举、心跳维持、日志复制、冲突任期/索引快速回退（`XTerm`/`XIndex`/`XLen`）、持久化恢复与日志压缩快照（`InstallSnapshot`）。
   - **即时异步复制优化**：针对原版周期检查导致短时写入延迟高的问题，改造 `Start()` 在持久化日志后立即触发并行复制，在严格保持 Raft 多数派提交规则的前提下大幅提升写入吞吐。

2. **分片配置控制面（`pkg/shardctrler`）**
   - 基于独立 Raft 组管理单调递增的配置版本（`Join` / `Leave` / `Move` / `Query`）。
   - **确定性最小迁移均衡算法（`balance.go`）**：将 10 个分片均衡分配至在线副本组并最小化迁移次数；负载相同时按组号确定性打破平局，确保所有副本状态机输出完全一致。

3. **分片存储数据面（`pkg/shardkv`）**
   - **分片级状态机与部分交接并发服务（Partial Handoff）**：按配置版本维护每个分片的独立状态（`SERVING` / `PULLING` / `BE_PULLING` / `GC_CLEANUP`）。当某个迁出源组离线时，其余已就绪分片仍可无阻塞正常读写。
   - **端到端线性一致与幂等去重**：将客户端去重表 `(ClientID, SeqNum)` 随分片数据原子迁移并纳入快照，在网络分区、旧 Leader 隔离或节点重启重试时杜绝重复 `Append`。
   - **异步分片垃圾回收（GC）**：接收组完成分片安装后异步通知源组清理过期分片与状态，严格控制集群快照与内存占用。
   - **并发工程优化**：状态变化事件唤醒通道（`kv.wake`）+ 45ms 兜底检查、锁外按源组批量并发拉取 RPC、客户端 Leader 与配置缓存。

---

## 基准性能与验证结果

![并发吞吐量与整包耗时对照图](./assets/throughput_benchmark.png)

| 验证与压测项 | 结果 | 关键实测指标 |
| :--- | :---: | :--- |
| **并发写入吞吐压测（`TestThroughput`）** | **13,617 ops/s (+86.3%)** | 10 并发客户端 × 1,000 次线性一致 `Append`；由原版周期复制均值 7,310 ops/s 提升至 13,617 ops/s |
| **ShardKV 全套 13 项测试（连续 3 轮）** | **39 / 39 全部通过** | 整包均值耗时 **89.60s**（对照基线 94.83s），含 `TestChallenge1Delete`（垃圾回收上限 ≤ 117KB）、`Unaffected`、`Partial` |
| **Go 数据竞态检测（`-race`）** | **0 竞态** | `pkg/mr`、`pkg/shardctrler`、`pkg/shardkv` 及分片交接追踪测试全量零竞态 |
| **Raft 完整回归测试（2A/2B/2C/2D）** | **25 / 25 全部通过** | 覆盖选主、不可靠网络、崩溃重启及快照安装全部边界场景 |

---

## 快速运行

仅需 **Go 1.22+**（无需外部部署节点，所有测试基于进程内模拟不可靠网络 RPC 运行）：

```bash
# 运行 MapReduce 与配置中心测试
go test -count=1 -v ./pkg/mr ./pkg/shardctrler

# 运行分片 KV 全套测试（含挑战项）
go test -count=1 -v -timeout=240s ./pkg/shardkv

# 开启竞态检测
go test -race -count=1 -v -timeout=300s ./pkg/shardctrler ./pkg/shardkv

# 运行并发写入吞吐压测与部分迁移实时状态追踪
go test -tags lab4extra -count=1 -v -run '^TestThroughput$' ./pkg/shardkv
go test -tags lab4trace -count=1 -v -run '^TestHandoffTrace$' ./pkg/shardkv
```

更多状态机转换细节与故障排查案例见 [docs/design.md](./docs/design.md)。
