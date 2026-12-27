# `FStream` 文档导航与概要总览

## 1. 概要介绍（Executive Summary）

`FStream` 验证了在 [`FStore`](https://github.com/youyou-myheart/FStore) 与 [`fstore-rsm`](https://github.com/youyou-myheart/fstore-rsm) 之上构建**无盘云原生流存储（Distributed Log / Message Queue）**的极简架构：

- **无本地盘 Broker**：Broker 进程完全不依赖本地持久化盘，所有分区日志、冷分段与消费组状态均由 FStore 强一致托管；节点宕机后任意新节点秒级接管，零数据重平衡搬迁。
- **内置原生冷热分层**：无需外挂独立 S3，历史分段自动封存为 `FST1` 二进制不可变 Blob 下沉至 **FStore Cold RS EC Space**（1.5× 冗余），冷热数据透明连续消费。
- **极致读写性能**：`FST1` 零反射二进制编解码 + Greedy Zero-Linger Group Commit + 不可变分段缓存 + `O(log N)` Offset 二分定位。

## 2. 目录结构

| 路径 | 职责 |
| :--- | :--- |
| `internal/broker/broker.go` | Topic/Partition 生命周期、Group-Commit 生产、长轮询消费、冷热封存、Consumer Group CAS 与 HTTP 路由 |
| `internal/broker/codec.go` | 零反射 `FST1` 二进制记录编解码器 |
| `cmd/fstream-broker` | 独立 Broker 服务进程入口（默认 `:9200`） |
| `tests` | 多分区 E2E、故障注入与吞吐/缓存准入测试门禁 |

## 3. 文档地图

- 架构与协议细则 → [architecture.md](architecture.md)
- 特性与配置说明 → [features.md](features.md)
- 测试与 CI 体系 → [testing.md](testing.md)
- 性能分析与优化 → [performance.md](performance.md)
- API 与使用指南 → [usage.md](usage.md)
