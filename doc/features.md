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
