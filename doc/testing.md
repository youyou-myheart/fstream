# `FStream` 测试体系文档

## 一、五层测试矩阵

| 层级 | 命令 / 位置 | 覆盖范围 |
| :--- | :--- | :--- |
| **1. 单元测试 (UT)** | `make ut` (`./internal/...`) | `FST1` 二进制编解码与坏包拦截、Produce/Consume、自动冷分层、Long-Poll 唤醒、Consumer Group、HTTP API |
| **2. 端到端测试 (E2E)** | `make e2e` (`./tests/...`) | 4 分区 Key 路由 100 条写入、自动冷分层、正常关闭与重启全分区校验 |
| **3. 故障与混沌测试 (Fault)** | `make fault` (`./tests/...`) | 瞬态 WAL `Append` 注入失败 + 幂等重试、Cold Tier 封存失败保护热数据不丢、强崩溃切主恢复 |
| **4. 准入测试门禁 (Gate)** | `make gate` (`./tests/...`) | 4 分区并发批写吞吐 `>= 20,000 rec/s` + 100 次缓存冷段消费 `ReadBlob RPC == 0` |
| **5. CI 流水线 & 真实 9 节点 FStore** | `make pipeline` / `.github/workflows/ci.yml` / `fstore-ecosystem-onebox.py` | 真实 `fstream-broker` 二进制连接 9 节点 FStore → 写数据 → 自动冷分层 → 消费组提交 → **`SIGKILL` 强杀重启零丢数验证** |

## 二、运行命令

```bash
# 本地完整流水线
make pipeline

# 分层执行
make ut && make e2e && make fault && make gate && make bench
```
