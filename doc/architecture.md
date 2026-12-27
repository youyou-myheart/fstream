# `FStream` 架构与详细设计文档

## 一、概要架构

```mermaid
flowchart TD
    Prod["Producers (HTTP / Batch)"] --> BR["fstream-broker (:9200)<br/>Key Hash Router + Immutable Segment Cache"]
    Cons["Consumers (Long-Poll / Groups)"] --> BR
    BR --> P0["Partition 0: fstore-rsm Engine<br/>(FST1 Binary WAL + Hot Ring)"]
    BR --> P1["Partition 1..N: fstore-rsm Engine"]
    BR --> CG["Consumer Groups<br/>(FMeta route_key CAS)"]
    P0 --> Hot[("FStore Hot Pool (3x NVMe)<br/>Active WAL Blobs")]
    P0 -->|"SealAndTierPartition"| Cold[("FStore Cold Pool (RS EC 1.5x)<br/>Immutable FST1 Segment Blobs")]
    CG --> FMeta[("FStore FMeta KV / FHA")]
```

---

## 二、详细设计

### 1. 分区独立状态机（Per-Partition `fstore-rsm`）
- 每个 `(topic, partition)` 拥有独立 Domain `fstream-{topic}-p{id}` 与专属 `rsm.Engine`（零跨分区锁竞争）。
- 生产路径将 `[]Record` 直接编码为 `FST1` 二进制载荷提交 `Engine.Submit(ctx, requestID, payload)`，由 `fstore-rsm` 执行 Greedy Group Commit 落盘后应用至 `partitionFSM`，分配严格单调递增的 64 位 `Offset` 并广播唤醒所有等待中的长轮询消费者（`close(notifyCh)`）。

### 2. `FST1` 零反射二进制分段格式（`internal/broker/codec.go`）
替代 JSON + Base64 编码，消除 33% 体积膨胀与反射开销：

| 字段 | 长度 | 说明 |
| :--- | :--- | :--- |
| `Magic` | `4 B` | 固定 `"FST1"` |
| `Count` | `4 B` | 记录总数 `uint32` |
| `Record[i]` | 变长 | `Offset(8B) \| TimestampMS(8B) \| KeyLen(4B) \| Key \| ValLen(4B) \| Val \| HeaderCount(2B) \| [K/V...]` |

### 3. 冷热分层与不可变分段缓存
- **封存（`SealAndTierPartition`）**：当热环形缓冲达到 `TopicConfig.SealRecords` 或收到运维 `POST .../tier` 时，将热记录编码为不可变 `FST1` Blob 写入 **FStore Cold EC Pool**，向本分区 `rsm.Engine` 提交 `seal` 元数据并触发 `Checkpoint` 回收旧 WAL，随后释放热 RAM 缓冲。
- **跨冷热无缝消费**：`Consume` 先通过 `Engine.Read`（0 RPC 本地安全读租约）获取覆盖 `offset` 的 `[]SealedSegment` 与热尾记录；对历史分段优先命中内存 `segCache`（key 为不可变 `BlobSeqID`，上限 128 段），未命中才读 FStore Cold Blob；段内通过 `sort.Search` 以 `O(log N)` 精准定位起始偏移。

### 4. Consumer Group 状态机
- 每个消费组独占一个 FMeta `route_key = "fstream-cg:{group}"`，使用乐观 CAS（`ConditionalWrite`）原子推进 `Generation`、更新成员心跳、执行确定性排序 Round-Robin 分区分配与 `topic:partition -> nextOffset` 偏移持久化。
