# `FStream` — Cloud-Native Distributed Log Stream & Queue on `FStore` + `fstore-rsm`

`FStream` 是基于 [`FStore`](https://github.com/youyou-myheart/FStore) 与 [`fstore-rsm`](https://github.com/youyou-myheart/fstore-rsm) 构建的存算分离分布式消息队列与日志流引擎（架构思想对标 Apache Pulsar/BookKeeper 与 Kafka Tiered Storage）。

## 文档目录（`doc/`）

| 文档 | 内容说明（概要 + 详细） |
| :--- | :--- |
| [doc/README.md](doc/README.md) | 项目概要总览、架构速览与文档导航 |
| [doc/architecture.md](doc/architecture.md) | 按 Partition 独立 `fstore-rsm`、二进制 `FST1` 分段格式、冷热 EC 分层与 Consumer Group 详细设计 |
| [doc/features.md](doc/features.md) | 特性总览矩阵、长轮询 Tailing、幂等生产、自动冷分层与一致性边界说明 |
| [doc/testing.md](doc/testing.md) | UT / CI 流水线 / 准入测试门禁 / 多分区 E2E / 故障注入与真实 9 节点 FStore `SIGKILL` 演练手册 |
| [doc/performance.md](doc/performance.md) | 性能剖析与优化报告（Produce **26.7× 提速 / 1.38M rec/s**，冷分段消费 **552.6× 提速 / 分配降 99.8%**） |
| [doc/usage.md](doc/usage.md) | 5 分钟上手、完整 HTTP REST API、Linux FStore 生产启动参数与运维指南 |

## 快速开始

```bash
# 运行完整本地 CI 流水线（vet + UT + E2E + Fault + Gate + Bench）
make pipeline

# Linux 真实 FStore + FHA 编译
CGO_ENABLED=1 go build -tags="fstore fha" -o bin/fstream-broker ./cmd/fstream-broker
```
