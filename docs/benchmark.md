# Benchmark — M1-A 关注流缓存 + M3 读路径

日期：2026-12-01
工作副本：`~/projects/feed-quality`
基线：`01972a0`（worktree `~/projects/feed-quality-baseline`）
改造：M1-A `45s ±10s` 抖动 + 回源 singleflight
数据集 hash：`9cab849bcd1db3761dd2a8c96262a636e0f6de9ced56459130dfe83ac4f301f5`
数据集：100 用户 / 1000 视频 / 每人关注 20（`bench/seed`）

## 方法

- k6 v1.8.3，`constant-arrival-rate` 300 RPS、60s、3 次取中位。
- 冷缓存：`FLUSHALL` 后直接测；热缓存：同一脚本预热 10s 后测。
- DB QPS：`SHOW GLOBAL STATUS LIKE 'Questions'` 测量窗口差值 / 墙钟时间。
- 原始 summary JSON：`backend/bench/raw/<label>-<scenario>-<mode>-<timestamp>.json`。
- 基线/改造使用同一数据集 hash、同一 k6 脚本、同一套容器；先跑基线，后跑改造。
- 本机 `CGO_ENABLED=0` 且无 gcc，单测只能不带 `-race` 跑（CI 仍需补 `-race`）。

## 结果（3 次中位；括号为 min–max）

| 场景 | 指标 | 基线 24h | M1-A 45s±10s | 变化 |
|---|---|---|---|---|
| S1 cold `/feed/listLatest` | p95 | 0.97ms (0.93–1.06) | 1.23ms (1.18–1.49) | +0.26ms |
| S1 | DB QPS | 1.70 | 1.70 | 0 |
| S2 hot `/feed/listLatest` | p95 | 0.96ms (0.87–1.10) | 1.18ms (0.93–1.36) | +0.22ms |
| S2 | DB QPS | 1.26 | 1.24 | −0.02 |
| S3 hot `/feed/listByFollowing` | p95 | 1.07ms (1.06–1.14) | 1.53ms (1.45–1.63) | +0.47ms |
| S3 | DB QPS | **1.25** | **5.25** (4.55–6.38) | **+4.00 QPS（本端点 +320%）** |
| S4 hot `/feed/listByPopularity` | p95 | 2.44ms (2.37–2.47) | 2.66ms (2.62–3.24) | +0.22ms |
| S4 | DB QPS | 297.6 | 298.2 | +0.2% |
| 错误率（全部场景） | 非 2xx+超时 | 0% | 0% | 0 |

**全局混合 DB QPS**（S1–S4 等权、取各场景中位）：基线 `301.9`，M1-A `306.4`，**+1.5%**，低于 §5 的 ≤+20%。

S3 单端点从 1.25 涨到 5.25 QPS：相对增幅很大，但绝对增量 4.0 QPS，且只发生在关注流；这是 45s TTL 的预期代价。报告不得只写“+320%”而不给绝对值和全局口径。

## S5 发布→可见

| | 基线 24h | M1-A 45s±10s |
|---|---|---|
| 5 分钟内可见 | **1/20**（1 条 1s，缓存写入偶发未成功，轮询回源） | **20/20** |
| min / 中位 | — / — | 35.1s / 45.1s |
| p95 | — | **54.2s** |
| max | — | 55.1s |
| visibility_fail | 19 | **0** |

M1-A 满足“发布→可见 p95 ≤60s”。基线按 §7 的写法记录为：**TTL 24h 设计上限，实测 5 分钟内 19/20 不可见**；剩余 1/20 是缓存未命中导致的偶发直读，不能据此声称基线可用。

首轮 60s 基准 + ±10s 抖动实测 p95=69.2s、max=70.2s，超过 ≤60s 验收线；因此把基准下调到 45s（抖动仍 ±10s，TTL 35–55s），本轮为下调后的最终结果。

## S7 分页正确性

- `/feed/listLatest` 100 页 × limit 10：1000 条、1000 唯一、0 重复，`has_more` 正常收敛。
- 基线与 M1-A 均通过。

## 结论

1. M1-A 达到验收：S5 p95 54.2s ≤60s；错误率 0%；全局混合 DB QPS +1.5% ≤+20%。
2. S3 端点 DB QPS 绝对 +4.0 QPS，p95 +0.47ms（1.07→1.53ms），是短 TTL 的代价，记录但不阻塞验收。
3. S1/S2/S4/S7 无功能性回归；亚毫秒级 p95 差异包含运行顺序/主机负载漂移，未做统计显著性检验。
4. 基线 S5 暴露了一个真实缺陷：预热请求的缓存写入复用了查询前的 50ms ctx，冷启动并发下写入可能被跳过，导致轮询回源。M1-A 的 `setFollowingFeedCache` 在回源完成后新建 50ms ctx，减少了该问题；20/20 的成功也与之相符。
5. S4 的 hot ZSET 在种子数据中为空，实际测的是 `ListByPopularity` 的 DB fallback 路径，不是热榜 ZSET 路径；M3 优化热榜时需补热 ZSET 数据后再测。

## 复现

```bash
cd ~/projects/feed-quality
sg docker -c 'docker compose up -d mysql redis rabbitmq'
cd backend
export JWT_SECRET=feedsystem-dev-secret-key
go run ./bench/seed -reset
CONFIG_PATH=configs/config.compose-local.yaml go run ./cmd

cd bench
./run.sh s1_latest_cold cold m1a-final
./run.sh s2_latest_hot  hot  m1a-final
go run ./bench/seed -tokens-only   # 每次 S3/S5 前刷新 15 分钟 token
./run.sh s3_following   hot  m1a-final
./run.sh s4_popularity  hot  m1a-final
./run.sh s7_pagination  cold m1a-final
MAX_POLL_SECONDS=300 ./run.sh s5_visibility cold m1a-final
```

基线：`git worktree add ~/projects/feed-quality-baseline 01972a0`，停掉改造版 API 后从该 worktree 启动，重复同样命令并把 label 换成 `baseline`。

## M3 读路径与观测（对比 M1-A，同一数据集/机器）

M1-A 之后又加了：`GetVideoByIDs` 批量 IN + 批量 singleflight + 30s 空值缓存、热榜 `ZUnionStore` singleflight、DB 连接池 50/10、GORM 200ms 慢查询、`/metrics`（HTTP/缓存/DB 池/MQ）、HTTP server 超时+优雅退出。

| 场景 | 指标 | M1-A | M3 | 变化 |
|---|---|---|---|---|
| S1 cold `/feed/listLatest` | p95 | 1.23ms | 0.78ms | **−36.5%** |
| S1 | p99 | 1.50ms | **0.99ms** | **−34.0%** |
| S1 | DB QPS | 1.70 | **1.28** | **−24.7%** |
| S2 hot `/feed/listLatest` | p95 | 1.18ms | 0.78ms | −33.5% |
| S2 | p99 | 1.56ms | 1.00ms | −36.2% |
| S2 | DB QPS | 1.24 | 1.25 | +0.8% |
| S3 hot `/feed/listByFollowing` | p95 | 1.53ms | 1.08ms | −29.8% |
| S3 | DB QPS | 5.25 | 5.20 | −1.0% |
| S4 hot `/feed/listByPopularity` | p95 | 2.66ms | 2.24ms | −15.7% |
| S4 | DB QPS | 298.2 | 298.6 | +0.1% |
| S5 发布→可见 | p95 / max | 54.2s / 55.1s | 53.2s / 55.2s | 持平，20/20 可见 |
| S7 分页 | 正确性 | 通过 | 通过 | 1000 唯一 / 0 重复 |

验收口径：对比 M1-A，冷缓存 p99 −34%（满足 ≥20%）、DB QPS −24.7%；但对比原始基线（`01972a0`），S1 p99 1.22→0.99ms（−19%）、p95 0.97→0.78ms（−20%）、DB QPS 1.70→1.28（−24.7%），“p99 ≥20% 或 DB QPS ≥30%”未被稳健满足。M1-A 与原始基线的 S1 差异来自同一读路径代码的运行漂移，因此 p99 改善区间保守记为 **19–34%**。热缓存：S2/S4 p95 下降，S3 基本持平（vs 原始基线 p95 +0.8%、p99 +9.8%）。

`/metrics` 验证（未加 Prometheus/Grafana 容器，用 curl 抓取）：

```bash
curl -s localhost:8080/metrics | grep feed_http_requests_total
curl -s localhost:6060/metrics | grep feed_db_pool
curl -s localhost:6061/metrics | grep feed_mq_
```

实测样本：`feed_cache_requests_total{layer="l1",result="hit"}` 约 1.17M、`feed_db_pool_open_connections` 10、`feed_http_requests_total{route="/feed/listLatest",status="200"}` 117k。

说明：
- S1 的“冷”只覆盖 FLUSHALL 后的首批请求，p99 改善来自首屏批量回源；DB QPS 降幅来自把每 ID 一次查询合并为一次 `IN` 查询。
- 空值缓存（30s）未被数据集触发（没有已删除视频），因此没有对应的 QPS 数字。
- S3/S4 的 p95 下降也包含连接池/日志配置的贡献，未做单独归因。
- 仍未做：Prometheus/Grafana 容器、F3 timeline 新鲜度检测。
