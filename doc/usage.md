# `FStream` 使用介绍与运维指南

## 一、快速启动

### 1. 本地内存模式体验
```bash
make build
./bin/fstream-broker -listen=:9200 -node-id=broker-1
```

### 2. Linux 生产模式（对接真实 FStore Hot + Cold EC Pool）
```bash
CGO_ENABLED=1 go build -tags="fstore fha" -o bin/fstream-broker ./cmd/fstream-broker
./bin/fstream-broker \
  -listen=:9200 \
  -node-id=broker-1 \
  -fstore-master=10.0.0.10:8090 \
  -fstore-hot-pool=eco-hot \
  -fstore-cold-pool=eco-cold
```

## 二、完整 HTTP API 参考

```bash
# 1. 创建 Topic（4 分区，每 1024 条自动封存下沉 Cold EC Pool）
curl -s -X POST http://127.0.0.1:9200/v1/topics -H 'Content-Type: application/json' -d '{
  "name": "ai-events", "partitions": 4, "seal_records": 1024, "auto_tier_cold": true
}'

# 2. 生产消息（key/value 为 base64 编码字节；省略 partition 则按 key 哈希路由）
curl -s -X POST http://127.0.0.1:9200/v1/topics/ai-events/produce -H 'Content-Type: application/json' -d '{
  "partition": 0,
  "request_id": "prod-001",
  "records": [{"key": "azA=", "value": "aGVsbG8tZnN0cmVhbQ=="}]
}'

# 3. 消费消息（支持 wait_ms 长轮询实时 Tailing）
curl -s "http://127.0.0.1:9200/v1/topics/ai-events/partitions/0/consume?offset=0&limit=50&wait_ms=2000"

# 4. 手动触发分段封存并下沉至 Cold EC Space
curl -s -X POST "http://127.0.0.1:9200/v1/topics/ai-events/partitions/0/tier?cold=true"

# 5. Consumer Group 加入、提交与查询偏移
curl -s -X POST http://127.0.0.1:9200/v1/groups/cg1/join -H 'Content-Type: application/json' -d '{"member_id":"w1","topic":"ai-events"}'
curl -s -X POST http://127.0.0.1:9200/v1/groups/cg1/commit -H 'Content-Type: application/json' -d '{"topic":"ai-events","partition":0,"next_offset":1}'
curl -s http://127.0.0.1:9200/v1/groups/cg1/offsets
```

## 三、监控与探针
- 健康检查：`GET /healthz`
- Prometheus 指标：`GET /metrics`（`fstream_produced_records_total`、`fstream_consumed_records_total`、`fstream_cold_tiered_segments_total`）


---

## v2 Kafka 网关、FHA 与容器部署

```bash
# 同时启用 HTTP API (:9200) + Kafka Wire Protocol (:9092) + 定期 Retention 回收
./bin/fstream-broker \
  --listen=:9200 --kafka-listen=:9092 --node-id=fstream-1 \
  --fstore-master=127.0.0.1:8100 --fstore-hot-pool=default --fstore-cold-pool=ec_cold \
  --retention-sweep=30s --session-timeout=30s

# 使用 5-voter 原生 FHA Paxos 作为分片高可用权威层（需 Linux -tags="fstore fha" 构建）
./bin/fstream-broker \
  --authority=fha --fha-shard=101 --fha-voters=v1,v2,v3,v4,v5 --fha-bootstrap=true

# Docker Compose 启动
docker compose -f deploy/docker-compose.yml up --build
```
