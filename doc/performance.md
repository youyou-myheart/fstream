# `FStream` 性能测试、瓶颈分析与优化报告

## 一、瓶颈分析与优化措施

### 瓶颈 1：JSON + Base64 序列化开销与固定 2ms Linger
- **根因**：初版在 WAL 热路径与 Sealed Segment 中均采用 `encoding/json` 序列化 `Record`（`[]byte` 字段被 Base64 膨胀 33% 且高反射分配），同时分区 RSM 固定 2ms `BatchLinger` 限制了并发吞吐。
- **优化**：实现零反射 **`FST1` 二进制编解码器**（`internal/broker/codec.go`），在 `Produce`、`partitionFSM.Apply` 与 `SealAndTierPartition` 全链路切换二进制；启用 `fstore-rsm` Greedy Zero-Linger 合批。

### 瓶颈 2：每次冷段消费重复读取并全量反序列化整个 Segment
- **根因**：初版 `Consume` 每次读历史冷段都调用 `ReadBlob` + `json.Unmarshal` 500 条记录（单次 407 µs、243 KB 内存、1,030 次分配）并线性扫描 Offset。
- **优化**：引入基于不可变 `BlobSeqID` 的 **`segCache` 分段缓存** + **`sort.Search` 二分定位**。

## 二、优化前后实测对比（Apple M1, Go 1.24.4）

| Benchmark | 优化前 (Before) | 优化后 (After) | 提升幅度 |
| :--- | ---: | ---: | :--- |
| `BenchmarkFStreamProduceBatch-8` (16 rec/batch, 4 分区) | `310,945 ns/op` / `63 allocs` | **`11,628 ns/op`** (~**1,376,000 rec/s**) / **`18 allocs`** | **26.7× 提速**，分配 **`-71%`** |
| `BenchmarkFStreamConsumeColdSegment-8` (50 rec/fetch) | `407,672 ns/op` / `243,532 B` / `1,030 allocs` | **`737.7 ns/op`** / **`4,160 B`** / **`2 allocs`** | **552.6× 提速**，内存 **`-98.3%`**，分配 **`-99.8%`** |
| `TestAcceptanceGateFStream` (`-race`) | — | Produce **714,884 rec/s**，100 次冷段消费 **0 ReadBlob RPC** | 远超准入门槛 |

## 三、真实 9 节点 FStore 集群联调结果
- 真实 `fstream-broker (-tags="fstore fha")` 接入 9 节点 FStore（Hot + Cold 双 Pool），完成建 Topic、8 条顺序写入触发自动冷分层、Consumer Group 偏移提交、`SIGKILL` 进程强杀与新节点重启，全量 8 条消息与偏移 `8` 100% 零丢数恢复。


---

## v2 实测结果（Apple M1, Go 1.24.4）

| 基准项 | v2 实测 | 内存/分配 | 说明 |
| :--- | :--- | :--- | :--- |
| `BenchmarkFStreamProduceBatch-8` | `14,064 ns/op` | `219,097 B / 21 allocs` | 准入吞吐 `787,563 rec/s`（异步 Seal 不阻塞写路径） |
| `BenchmarkFStreamConsumeColdSegment-8` | `3,212 ns/op` | `11,968 B / 8 allocs` | 字节预算 LRU 缓存命中，0 ReadBlob RPC |
| `BenchmarkFST2SparseIndexRangeRead-8` | `22,389 ns/op` | `135,603 B / 38 allocs` | 512 条压缩冷段中按稀疏索引精准 Range-Read 16 条 |
