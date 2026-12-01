# Design fixes — 缺陷与改造对照

日期：2026-12-01
基线：`01972a0`（upstream `LeoninCS/feedsystem_video_go@7c1c27d`）
数据集 hash：`9cab849bcd1db3761dd2a8c96262a636e0f6de9ced56459130dfe83ac4f301f5`

## F1 关注流缓存 24h 不随发布失效（M1，已验收）

| | 基线 | M1-A |
|---|---|---|
| TTL | 24h 固定 | 45s 基准 ±10s 抖动（35–55s） |
| 回源并发 | Redis 锁 + 5×20ms 轮询 | 进程内 singleflight + 跨实例 Redis 锁（尽力） |
| 发布后可见 | 19/20 在 5 分钟内不可见 | 20/20 可见，p95 54.2s，max 55.1s |
| DB QPS | S3 1.25 | S3 5.25（绝对 +4.0）；全局混合 +1.5% |
| 错误率 | 0% | 0% |

代码：
- `internal/feed/service.go`：`followingCacheTTL/followingCacheJitter`、`fillFollowingFeedCache`、`get/setFollowingFeedCache`、`followingCacheTTLWithJitter`。
- 单测：`internal/feed/service_test.go`（抖动边界、singleflight 去重、过期重载、TTL 落盘）。
- 报告：`docs/benchmark.md`。

取舍：首轮 60s+±10s 的 p95=69s，超过 ≤60s 验收线，因此基准下调到 45s；M1-B（版本键+发布 fanout）未做，A 已满足验收。

## F2 异步重试/DLX/幂等不一致（M2，已验收）

基线问题：
- like/comment/social/popularity 各自复制一份“重试 3 次后 Ack 丢弃 + handler sleep”代码；
- timeline consumer Redis 失败 `Nack(true)` 无限重入队；
- 主队列声明了 DLX，但每个 `<queue>.dlx` 都 bind `#`，所有死信串到所有 DLQ；
- `Nack(requeue=true)` 不产生 `x-death`，原“x-death 计数”方案不可行；
- comment 重复投递会重复插入；popularity 重复投递会重复 ZINCRBY；like 插入与两个计数是三次独立写。

改造：
1. `internal/middleware/rabbitmq/dlx.go`
   - 主队列 `x-dead-letter-routing-key=<queue>`，每个 `<queue>.dlx` 只 bind 自己的 queue 名；
   - `retry.events` + `<queue>.retry.{0,1,2}`，TTL 1s/5s/15s，过期回投原队列；
   - `x-retry-count` 显式计数，保留 `x-original-exchange/routing-key` 供重放。
2. `internal/worker/consumer.go`
   - 统一 `RunConsumer`/`RunBatchConsumer`：失败分类、超限 DLQ、去掉 handler sleep；
   - `FAIL_RATE` env-gated 注入钩子；进程内 `ConsumerSnapshot()` 计数（M3 接 Prometheus）。
3. 幂等：
   - comment：`video.ProcessedEvent` + `CreateCommentOnce` 事务（事件、评论、popularity 原子提交）；
   - popularity：Redis Lua 原子“SETNX 去重 + ZINCRBY + EXPIRE”；
   - like：`ApplyLikesBatch` 批量预查询 + 批量插入 + CASE 聚合计数，同事务提交；重复 pair 不再改计数。
4. outbox：`retry_count/next_retry_at/last_error`，成功标记 `sent` 不删除，失败按指数退避重试。
5. DLQ 工具：`cmd/dlq` list/replay。

验收：
- 1000 个 like 事件（发 2000 条，20% 注入）：1000 行、计数 +1000、DLQ 2 条可重放且幂等；
- comment/popularity 各 100 事件（发 200 条）：重复影响 0；
- 1 万积压 3.82s 恢复（<60s）；逐事件事务版本 133s（~9ms/commit）。
- 报告：`docs/fault-injection.md`。

## F4 读路径逐 ID 查库 + 无空值缓存（M3，已验收）

基线：
- `GetVideoByIDs` 对每个 L2 未命中 ID 起一个 goroutine + 一次 `GetByIDs`；
- 无负缓存，已删除 ID 每次打 DB；
- 热榜 `ZUnionStore` 60 个 key 无 singleflight；
- 无 DB 池/慢查询/指标，HTTP server 用 `r.Run` 无超时/优雅退出。

改造：
1. `internal/feed/service.go`
   - L3 改为一次批量 `IN` 查询；
   - 以排序后的 ID 集合为 key 做 singleflight；
   - 未查到的 ID 写 `"null"` 到 Redis 30s（负缓存），L2 命中负值时直接跳过 DB；
   - 新增 `feed_video_shortfall_total` / `feed_video_query_errors_total`，避免静默截断；
   - 热榜合并用 `sf:hot:merge:<minute>` singleflight。
2. `internal/db/db.go`：`SetMaxOpenConns(50)`、`SetMaxIdleConns(10)`、`SetConnMaxLifetime(30m)`；GORM `logger.Warn` + 200ms 慢查询。
3. `internal/observability/metrics.go` + router/pprof：HTTP histogram、缓存 L1/L2 命中、DB 降级、DB 池、goroutine、MQ 计数；`/metrics` 挂在 8080、6060、6061。
4. `cmd/main.go`：`http.Server`（ReadHeaderTimeout 5s、ReadTimeout 60s、IdleTimeout 60s；WriteTimeout=0 以兼容 SSE）+ SIGTERM 优雅退出。

验收：
- 对比 M1-A：S1 冷缓存 p99 1.50→0.99ms（−34%），DB QPS 1.70→1.28（−24.7%）；
- 对比原始基线（`01972a0`）：S1 p99 1.22→0.99ms（−19%）、p95 0.97→0.78ms（−20%）、DB QPS −24.7%；M1-A 与原始基线的 S1 差异属同一读路径代码的运行漂移，p99 改善区间保守记为 19–34%，阈值未被稳健满足；
- S2/S4 p95 下降，S3 基本持平（vs 原始基线 p95 +0.8%、p99 +9.8%）；
- S5 20/20 可见（p95 53.2s），S7 1000 唯一/0 重复；
- `/metrics` 可抓取 HTTP/缓存/DB 池/MQ 指标。
- 报告：`docs/benchmark.md`。

未覆盖：空值缓存没有删除视频数据集可测；未加 Prometheus/Grafana 容器，按 `/metrics` 抓取验证。

## 待办

- F3 timeline 新鲜度检测/自愈、F5 游标单位：后续里程碑。
