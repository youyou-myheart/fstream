# `FStream` — Cloud-Native Distributed Log Stream & Queue on `FStore` + `fstore-rsm`

`FStream` 是基于 [`FStore`](https://github.com/youyou-myheart/FStore) 与 [`fstore-rsm`](../fstore-rsm) 构建的存算分离分布式消息队列与日志流引擎（架构思想对标 Apache Pulsar/BookKeeper 与 Kafka Tiered Storage）。

## 核心架构特性

- **按 Partition 独立 `fstore-rsm` 状态机与 Group Commit WAL**：每个分区拥有独立的 FStore `BlobWriter` 微批合组通道，多分区写入零锁冲突，支持 `request_id` 幂等去重与原生 5 副本 FHA / KV Lease 选主。
- **内置不可变分段与原生 RS EC 冷热分层**：热数据实时落 FStore 3 副本 Hot Space 并支持长轮询实时消费（Tailing Long-Poll）；历史分段一键/自动封存为紧凑不可变 Segment Blob 并下沉至 **FStore 原生 Cold RS EC Space**（1.5× 冗余），支持 O(log S) 按 Offset 随机回溯读取，无需外挂独立 S3。
- **Consumer Group 偏移管理与确定性分区分配**：基于 FMeta `route_key` 强一致 KV 管理消费组 Generation、成员注册、分区 Round-Robin 分配与 Offset 提交。
- **零丢数崩溃恢复**：Broker 进程异常重启后，自动从 FStore Checkpoint + WAL 精确重建全部 Topic、Partition Offset、冷热 Segment 索引与消费组进度。

## 快速运行

```bash
go test -race -v ./...
CGO_ENABLED=1 go test -race -tags="fstore fha" -v ./...
```
