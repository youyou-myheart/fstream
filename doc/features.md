# `FStream` 特性说明文档

## 一、核心特性矩阵

| 特性 | 说明 |
| :--- | :--- |
| **多分区并行写与 Key 路由** | 支持显式指定 `partition` 或传入 `partition < 0` 按 `FNV-1a(key) % partitions` 确定性保序路由 |
| **幂等生产（Idempotent Produce）** | 支持 `request_id` 去重，重试返回原始 `base_offset`，杜绝重复消息 |
| **长轮询实时消费（Tailing Long-Poll）** | `consume?wait_ms=N` 在无新消息时零忙等阻塞在条件通道，有新写即刻微秒级唤醒 |
| **自动 / 手动 Cold EC 分层** | 支持按 `seal_records` 自动封存并下沉至 FStore Cold Pool，也支持按需调用 `/tier` |
| **不可变冷段缓存 + 二分检索** | 历史分段零 JSON 反射解码 + `O(log N)` Offset 定位，热点冷段读取 0 次 FStore RPC |
| **Consumer Group 协作** | 支持成员加入（`join`）、确定性 Round-Robin 分区分配、偏移提交（`commit`）与查询（`offsets`） |
| **无盘秒级故障恢复** | 进程被 `SIGKILL` 强杀后，重启自动从 FStore Catalog + RSM Checkpoint/WAL 全量恢复 |
| **Prometheus 可观测性** | `/metrics` 暴露 `fstream_produced_records_total`、`fstream_consumed_records_total`、`fstream_cold_tiered_segments_total` |

## 二、一致性语义
- **分区内严格 FIFO 有序**：同一分区内所有消费端观察到完全一致的 `Offset` 序列。
- **At-Least-Once / 幂等 Exactly-Once 生产**：携带稳定 `request_id` 可确保网络抖动重试零重复写入。


---

## v2 生产化增强特性（2026-12）

- **异步后台冷分层（非阻塞 `Produce`）**：达到 `SealRecords` 水位后通过非阻塞信号唤醒后台 Sealer 协程执行 Cold EC 落盘与 Checkpoint，消除同步写路径长尾 P99 尖刺。
- **`FST2` 压缩稀疏索引段与冷读 Range-Read**：冷段采用分块 Deflate 压缩 + 尾部稀疏 Offset/Timestamp 索引；大冷段消费通过 `ReadBlobRange` 仅读取目标块，配合字节预算 `pkg/lru` 缓存避免整段反序列化。
- **TTL / 容量 Retention 物理空间回收**：支持 Topic 级 `RetentionMS` / `RetentionBytes` 与定期 Sweeper（`EnforceRetention` + `POST .../retention`），通过 RSM `"trim"` 与 `DeleteBlob` 物理释放 FStore 空间。
- **Consumer Group 生产化升级**：新增 `Heartbeat` / `LeaveGroup` API、Session 超时自动剔除与 **Sticky 粘性 Rebalance**；将各分区 Offset 拆分为独立子 Key（`offset/<topic>/<partition>`），彻底消除跨分区并发提交 CAS 冲突。
- **延时消息、DLQ 与按时间戳 Seek**：支持 `Record.DeliverAtMS` 延时可见、`SendToDLQ()` 死信路由及 `OffsetForTime()`（`GET .../offset-for-time`）。
- **多 Broker 路由重定向 + SSE 实时流 + Kafka TCP 线协议**：非 Leader 节点自动查询 `LeaderInfo` 返回 `307 Temporary Redirect` + `X-FStream-Leader`；新增 `GET .../subscribe` SSE 实时推送；新增内置 Kafka 二进制 TCP 协议网关（`--kafka-listen=:9092`，支持 `ApiVersions`/`Metadata`/`Produce`/`Fetch`/`ListOffsets`/`OffsetCommit`/`OffsetFetch`）；CLI 支持 `--authority=fha`、`httpx` 鉴权限流与 `Dockerfile`/`docker-compose.yml`。


---

## v0.3.0 多节点集群调度、透明代理、完整 Kafka 消费组协议与 Helm

- **多 Broker 分区调度控制器（`ClusterMode`）**：Broker 在 FMeta `fstream-cluster` 注册心跳，基于 Rendezvous 一致性哈希自动划分分区归属，仅对所属分区 Campaign 成主；节点扩缩容或宕机时自动最小化迁移接管，暴露 `GET /v1/cluster/brokers` 与 `GET /v1/cluster/placement`。
- **透明反向代理转发（`ProxyToLeader`）**：非主节点可将收到的 HTTP `Produce`/`Consume` 请求透明反向代理至当前主节点（带 `X-FStream-Proxied-To` 响应头），免去客户端处理 `307` 重定向。
- **完整 Kafka Consumer Group 线协议**：`KafkaServer` 补齐 `FindCoordinator (10)`、`JoinGroup (11)`、`Heartbeat (12)`、`LeaveGroup (13)`、`SyncGroup (14)`，共支持 12 个标准 Kafka API。
- **Kubernetes Helm Chart**：新增 `deploy/helm/` StatefulSet 部署模板。
