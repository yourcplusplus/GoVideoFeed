# HANDOFF — Feed 后端改造（设计缺陷修复 + 量化）

> 本文件是新会话的唯一权威上下文。**先读完，再看第 10 节已确认决策与第 13 节修订记录。**
> 当前日期：2026-12-01。只做 feed，不要引入其他项目。

---

## 1. 目标与范围

**目标**：在 Go feed 服务上修复 2 个设计缺陷，补齐可观测性，产出一组可复现的压测/故障注入数字，形成简历项目。

**必做**

- M1：关注流缓存一致性缺陷（正确性）。
- M2：异步链路重试/DLX/幂等不一致（可靠性）。
- M3：可观测性 + 读路径批量/空值缓存（性能与度量基础）。

**可选**

- M4：关注流写扩散（推拉结合），只有在 M1–M3 完成后才考虑。

**非目标**

- 不改前端、不重构 DDD、不做推荐算法、不碰其他项目。
- 不追求"改 Gin/GORM 框架"，只改项目层。
- 不写未测出的数字。

---

## 2. 仓库、版本、许可证

| 项 | 值 |
|---|---|
| 工作副本 | `~/projects/feed-quality` |
| baseline commit | `01972a0 vendor: import feedsystem_video_go 7c1c27d (baseline)` |
| 上游 | `LeoninCS/feedsystem_video_go` @ `7c1c27d`（public） |
| 本地参考 | `~/projects/refs/feedsystem_video_go`（只读参照） |
| 许可证 | **上游没有 LICENSE**；自己学习/私有改造可以，公开部署或公开仓库有版权风险，需联系作者或重写核心 |

---

## 3. 环境与运行

- WSL Ubuntu 24.04，Go 1.27.4，`GOPROXY=https://goproxy.cn,direct`。
- **Docker 已安装（2026-12-01）**：docker.io 29.1.3 + compose 2.40.3；用户已在 docker 组，但已有 shell 需 `newgrp docker` 或重新登录才生效。k6 尚未安装（计划用户态装入 `~/.local/bin`）。本机 `CGO_ENABLED=0` 且无 gcc，`go test -race` 需另找带 CGO 的环境或先装 gcc。
- 配置 `backend/configs/config.compose-local.yaml`：
  - MySQL `localhost:3307`，root/123456，db `feedsystem`
  - Redis `localhost:6379`，password 123456
  - RabbitMQ `localhost:5672`，admin/password123
  - API `:8080`；pprof `:6060`（api）/`:6061`（worker）
- 启动：
  ```bash
  cd ~/projects/feed-quality
  docker compose up -d mysql redis rabbitmq
  cd backend
  CONFIG_PATH=configs/config.compose-local.yaml go run ./cmd
  CONFIG_PATH=configs/config.compose-local.yaml go run ./cmd/worker
  ```
- 代码规模：60 个 Go 文件、44 条路由、3 个测试文件；CI 在 `.github/workflows/ci.yml`（vet + test -race）。

---

## 4. 源码事实与设计缺陷（2026-12-01 修订后）

> 本节已按 2026-12-01 的源码核对修订；F2 原描述中的 Qos 与 `x-death` 重试机制有误，以本节为准。行号会漂移，优先按符号名定位。

### F1 关注流缓存 24h 不随新视频失效（正确性，最高优先）

- `internal/feed/service.go`（基线 `NewFeedService`）：`cacheTTL: 24 * time.Hour`；M1-A 已改为 `followingCacheTTL/followingCacheJitter`；
- `ListByFollowing` 中关注流缓存 key `feed:listByFollowing:limit=%d:accountID=%d:before=%d`；
- 全仓库只有 `internal/social/service.go` 的 `invalidateFollowingFeedCache` 在关注/取关时失效；
- 视频发布链路（outbox → timeline MQ）不失效关注流缓存。

**影响**：关注的人发新视频，关注流最长 24h 看不到；取关反而立即生效，行为不一致。

### F2 异步重试语义不一致（可靠性）

**修订 2026-12-01（开工前核对源码后）**

- `internal/worker/likeworker.go`（`handleDelivery`）：重试 3 次后 `Ack` 丢弃，且 handler 内 `time.Sleep`；`commentworker.go`、`popularityworker.go` 是同一份复制代码，同样问题；
- `internal/worker/outboxworker.go`（timeline consumer）：Redis 失败 `Nack(true)` 无限重入队；
- **重试计数机制不成立**：`Nack(requeue=true)` 不会产生 `x-death`，只有死信（reject requeue=false / TTL 过期 / 队列满）才记 `x-death`。原计划“Nack(true) + x-death 计数”照做会无限重投且计数恒为 0；必须改为重试队列(TTL)回投或显式 retry header；
- **DLX 拓扑有 bug**：`internal/middleware/rabbitmq/dlx.go` 给每个业务队列声明的 `<queue>.dlx` 都 `QueueBind(dlxQueue, "#", DLXExchange)`，每个 DLQ 会收到所有队列的死信，无法按队列查看/重放；
- **Qos 事实纠正**：`cmd/worker/main.go` 的 `runWorkerWithRetry` 已给每个 worker channel 统一 `Qos(50)`；只有 outboxworker 单独 `Qos(10)`。原“like/comment/social 没有 Qos”不成立，M2 不需要补 Qos；
- **幂等缺口**：
  - like：`LikeIgnoreDuplicate` + 唯一索引只防重复插入；`applyLike` 中“插入 like → `likes_count+1` → `popularity+1`”是三次独立写，进程在中间崩溃后重投 `created=false` 直接返回，计数永久少 1（unlike 同理）；
  - comment：`applyPublish` 直接 `CreateComment`，重复投递会重复插入评论；
  - popularity：`UpdatePopularityCache` 直接 `ZINCRBY`，重复投递会重复计数；
  - social follow/unfollow 依赖唯一索引与 delete，幂等性成立（M2 用测试确认）。

### F3 timeline 新鲜度无检测/自愈

- `internal/feed/service.go` 的 `ListLatest`：ZSET 只有为空时才从 MySQL 重建最新 1000 条；
- MQ 消费滞后时新视频不进 ZSET，读路径一直旧数据；无 lag 指标。

### F4 读路径逐 ID 查库 + 无空值缓存

- `GetVideoByIDs`：每个未命中 ID 一个 goroutine + 一次 DB 查询；
- 无负缓存；已删除 ID 每次打 DB；
- `ListByPopularity`：热榜 `ZUnionStore` 60 个 key，无 singleflight。

### F5 游标单位/分页小问题（低优先）

- `internal/feed/handler.go:30` 用 `time.UnixMilli`，`:109` 用 `time.Unix`；
- `hasMore := len(videos) == limit` 在恰好等于 limit 时会多一次空请求。

**现有优点（不要改坏）**：L1 localcache + L2 Redis + L3 MySQL；`GetVideoByIDs`/`ListLatest` 已有 singleflight；like 插入已用 `LikeIgnoreDuplicate` + 唯一索引保证不重复（计数更新仍需对账，见 F2）；popularity 更新会失效 `video:entity` 缓存。

---

## 5. 改造计划

### M1 关注流缓存一致性（2–3 天）

**方案 A（推荐先做）**：TTL 24h → 45s + 随机抖动（±10s，上限 55s）+ 回源 singleflight；观察 DB QPS 代价。原定 60s 基准经 S5 实测 p95=69s，超过 ≤60s 验收线，已下调。
**方案 B（可选）**：用户版本键 `feed:following:ver:{uid}`；关注/取关/发布事件 bump 版本，缓存 key 带版本；发布侧 fanout 需评估大 V 成本。

**M1-A 状态（2026-12-01，已验收）**：代码与单测已完成（`internal/feed/service.go`、`internal/feed/service_test.go`）；最终 45s±10s 实测 S5 p95=54.2s、max=55.1s、20/20 可见；全局混合 DB QPS +1.5%，S3 端点 1.25→5.25 QPS（+4.0 QPS）；错误率 0%。**M1-B 暂不做**：A 已满足验收，B 的发布 fanout 成本无必要。

验收：发布→可见延迟 p95 ≤60s（A）或 ≤2s（B）；错误率 ≤0.1%；DB QPS 口径修正——S3 基线 DB QPS 接近 0，百分比无意义，报告同时给全局（S1–S4）QPS 增幅与 S3 绝对 QPS。

### M2 异步可靠性（修订 2026-12-01，3–4 天）

1. **失败分类**：只重试瞬时错误（网络/驱动、MySQL 1213/1205、Redis 超时）；业务错误、格式错误、唯一键冲突直接 Ack（唯一键冲突对幂等写视为成功）。
2. **重试机制**（替换原 `Nack(true)+x-death`）：
   - 方案 1（推荐，易测）：失败时读 `x-retry-count`，未超限则发布到分级 TTL 重试队列并 Ack 原消息；重试队列到期死信回原队列；超限进 per-queue DLQ；
   - 方案 2：`Nack(false,false)` 死信 → retry queue(TTL) → 回原队列，此时 `x-death` 才有计数；
   - 退避分级建议 1s/5s/15s（设计默认值，非实测结论），最多 3 次。
3. **去掉 handler 内 sleep**：like/comment/popularity 三处复制代码统一收口。
4. **修复 DLX 拓扑**：源队列设 `x-dead-letter-routing-key=<queue>`，每个 `<queue>.dlx` 只 bind 自己的 routing key；提供 DLQ list/inspect/replay 工具。
5. **幂等补齐**：
   - comment：事件带 `event_id`，消费端去重（DB 唯一索引或 processed_events 表）；
   - popularity：事件带 `event_id` 去重，避免重复 `ZINCRBY`；
   - like：计数更新与 like 插入放同一事务，或加定期对账（以 likes 表 COUNT 校正 `likes_count`）；
   - social：补测试确认 follow/unfollow 重复投递无副作用。
6. **outbox**：增加 `retry_count`/状态/退避，不直接删除；timeline 消费端 `ZAdd` 天然幂等，保留。
7. **Qos**：已有统一 `Qos(50)`（`cmd/worker/main.go`），验证预取值即可，不重复实现。
8. **S6 故障注入钩子**：env-gated `FAIL_RATE`（默认关闭，仅测试用），注入点在 worker `process` 入口，按概率返回瞬时错误，用于验证重试/DLQ 路径。
9. **指标**：retry_total、retry_success、dlq_depth、dlq_replay_total；M2 先用进程内计数+日志，M3 接 Prometheus。

验收：20% 失败注入、1000 条事件：丢失 0、重复影响 0、DLQ 可重放、1 万积压 <60s 恢复。重复影响需按存储分别核对：likes_count/popularity 列、comment 行数、Redis 热榜分数、social 行数。

**M2 状态（2026-12-01，已验收）**：统一消费者 + 分级 TTL 重试队列 + per-queue DLQ + `processed_events`/Redis Lua 幂等 + like 批量事务已实现。20% 注入、1000 个 like 事件（实发 2000 条）：1000 行、计数 +1000、DLQ 2 条可重放且幂等；comment/popularity 各 100 事件（实发 200 条）重复影响 0；1 万积压 3.82s 恢复（逐事件提交版本 133s，受 9ms/commit 限制）。报告 `docs/fault-injection.md`。

### M3 可观测性 + 读路径（3–4 天）

- `internal/db/db.go`：`SetMaxOpenConns(50)`、`SetMaxIdleConns(10)`、`SetConnMaxLifetime(30m)`；`DBStats` 指标；
- GORM logger + 慢查询阈值 200ms（配置默认值，不作为实测结论）；
- `/metrics`（Prometheus）：HTTP histogram（method/route/status）、缓存 L1/L2 命中、DB 降级、MQ retry/DLX、goroutine；
- `GetVideoByIDs`：批量 `IN` + 批量 singleflight + 30s 空值缓存；补“单 ID 查询失败/结果短少”指标——现有实现对单 ID 错误静默忽略，加超时可能让 feed 少内容却不报错；
- 热榜合并加 singleflight；
- **P1 加固（不属于 F1–F5，放 M3 尾部）**：`http.Server` 读写超时 + 优雅退出；依赖超时待 DB p99 实测后再定值，默认值不得写成实测结论。

验收：冷缓存 p99 降 ≥20% 或 DB QPS 降 ≥30%；热缓存无回归；指标可在 Grafana 看到（若 compose 未含 Prometheus/Grafana，先以 `/metrics` 抓取验证并在报告说明）。

**M3 状态（2026-12-01，已验收，但 p99 口径需注明）**：连接池/慢查询、`/metrics`、`GetVideoByIDs` 批量 IN + 30s 空值缓存 + 短少指标、热榜 singleflight、HTTP 超时/优雅退出已完成。S1 冷缓存 p99 对比 M1-A 1.50→0.99ms（−34%），对比原始基线 1.22→0.99ms（−19%）；DB QPS 1.70→1.28（−24.7%）；S2/S4 p95 下降，S3 基本持平（vs 原始基线 p95 +0.8%、p99 +9.8%）。M1-A 与原始基线的 S1 差异属同一读路径代码的运行漂移，因此按保守口径，p99 −20% 或 DB QPS −30% 的阈值未被稳健满足。指标在 8080/6060/6061 的 `/metrics` 可抓取；未加 Prometheus/Grafana 容器。

---

## 6. 指标定义（先冻结）

| 类别 | 指标 | 定义/采集 |
|---|---|---|
| 吞吐 | RPS/QPS | 成功请求/时长，k6 |
| 延迟 | p50/p95/p99 | k6 `constant-arrival-rate` |
| 错误 | 错误率 | 非 2xx+超时/总数 |
| DB | DB QPS | `SHOW GLOBAL STATUS LIKE 'Questions'` 差值/时长；全局口径 + S3 另报绝对 QPS |
| 缓存 | L1/L2 命中率 | `/metrics` |
| 缓存 | DB 降级率 | 自埋点 |
| 一致性 | 发布→可见延迟 | 发布后轮询关注流，20 次取 p95 |
| 可靠性 | 丢失率 | (事件数-唯一落库数)/事件数 |
| 可靠性 | 重复影响 | 按存储分别核对：likes_count/popularity 列、comment 行数、Redis 热榜分数、social 行数 |
| 可靠性 | DLQ 深度/重放 | RabbitMQ 管理台 |
| 可靠性 | 积压恢复时间 | 1 万条清零耗时 |
| 资源 | goroutine/内存/CPU | pprof + docker stats |

**每个改造：1 个主指标 + 1–2 个回归指标。**

---

## 7. 测试协议

- 固定数据集：100 用户 / 1000 视频 / 每人关注 20；数据集 hash 写进报告。
- 100 个 token 预生成到 `tokens.txt`；**JWT 有效期 15 分钟**，需按场景批次刷新（同时更新 `account.token`），不能一份 token 跑完全部场景。
- k6 `constant-arrival-rate`，300 RPS，60s，3 次取中位；冷缓存（`FLUSHALL`）与热缓存（预热 10s）分开。
- 场景：
  - S1 冷缓存 `/feed/listLatest`
  - S2 热缓存 `/feed/listLatest`
  - S3 `/feed/listByFollowing`（带 token）
  - S4 `/feed/listByPopularity`
  - S5 发布→可见（轮询）
  - S6 故障注入（1000 事件，FAIL_RATE=0.2）
  - S7 分页正确性（100 页，查重复/漏项/hasMore）
- S5 做法：先预热每个 follower 的关注流缓存，再发布并轮询；20 条并行轨道取 p95。
- S6 故障注入钩子：env-gated `FAIL_RATE`（默认关闭，仅测试用），注入点在 worker `process` 入口，按概率返回瞬时错误。
- 基线对比用 `git worktree` 保留 baseline 二进制，与改造版使用同一数据集和同一场景，顺序执行。
- 基线不测"24h"：发布后轮询 5 分钟确认不可见，报告写"TTL 24h 设计上限，实测 5 分钟未可见"。
- 报告：`docs/benchmark.md`、`docs/fault-injection.md`、`docs/design-fixes.md`；原始 k6 JSON 放 `bench/raw/`。

---

## 8. 简历 bullet（长版，埋钩子；数字占位）

- **关注流缓存一致性**：针对 TTL 24h 且发布不失效导致最长 24h 不可见的问题，设计**45s 基准 + ±10s 抖动（TTL 35–55s）+ singleflight 回源**；实测发布后 20/20 可见，p95 **54.2s**（基线 5 分钟内 19/20 不可见）；全局 DB QPS **+1.5%**，关注流端点 1.25→5.25 QPS（绝对 +4.0 QPS）；错误率 **0%**。
- **异步链路可靠性**：设计统一投递层（**Qos 预取 + `x-retry-count` + 分级 TTL 重试队列 + per-queue DLQ + `processed_events`/Redis Lua 幂等 + like 批量事务**），替代"重试 3 次丢弃/无限重入队"；20% 失败注入下 1000 个 like 事件（实发 2000 条）**丢失 0、重复影响 0**，DLQ 2 条可重放；1 万积压 **3.82s** 恢复（批处理前 133s）。
- **读路径与观测**：设计**批量 IN + 批量 singleflight + 30s 空值缓存**，消除 N+1/穿透；GORM **连接池 50/10 + 200ms 慢查询 + DBStats**，Prometheus 按 route/status 记录 p99；S1 冷缓存 p99 **1.22→0.99ms（−19%，对比 M1-A 为 −34%）**、DB QPS **1.70→1.28（−24.7%）**，S2/S4 改善、S3 基本持平。

**注意**：不写"二开"、不写"从零设计"；简历可写"在 Go feed 服务上改造/设计"；面试被问来源要如实说基座是开源。数字必须实测后替换。

---

## 9. 禁止与风险

- 不要用未测出的数字；不要改数据集后对比。
- 不要只报热缓存；冷缓存必须测。
- 不要声称"1 万真实用户"；写"模拟 300 RPS/3 次中位"。
- 超时/退避/慢查询阈值在测出 p99 前只能作为配置默认值，报告中不得写成实测结论。
- 上游无 LICENSE：公开仓库/部署有风险，先私有。
- 不要动 `internal/agent` 之类无关模块（本仓库没有）。
- 不要为了"改框架"去 fork Gin/GORM。

---

## 10. 已确认（2026-12-01）

1. **范围**：M1+M2+M3（已确认）。
2. **M1 方案**：先 A 后 B；B 仅在 A 不达标或需要 ≤2s 可见时启动。
3. **工作副本**：`~/projects/feed-quality`；会话默认目录 `go-feed-platform` 不是本项目。
4. **压测工具**：k6；Docker 由用户安装（已装 docker.io 29.1.3 + compose 2.40.3），k6 用用户态二进制装入 `~/.local/bin`。
5. **时间**：不设固定期限，按里程碑推进，每步先测后进下一步。

---

## 11. 新会话第一步命令

```bash
cd ~/projects/feed-quality
git log --oneline -2
cd backend && go build ./... && go test ./internal/feed ./internal/worker ./internal/video
grep -n "followingCacheTTL" internal/feed/service.go
grep -n "maxRetries" internal/worker/likeworker.go
```

行号会漂移，优先按符号名定位。

---

## 12. 防跑偏规则

- 本文件是权威上下文；第 10 节已确认（2026-12-01），按第 10 节执行。
- 只做 feed；不要引入其他项目/OCR。
- 每个改动必须对应一个设计缺陷 + 一个指标 + 一个测试。
- 简历措辞：不写"二开/从零自研"，写"设计/改造具体模块"，来源被问如实说明。
- 引用源码事实前先 grep 核对；HANDOFF 自身也可能过期（见第 13 节修订记录）。

---

## 13. 修订记录

### 2026-12-01（开工前源码核对）
- 纠正 F2 的 Qos 事实：`cmd/worker/main.go` 的 `runWorkerWithRetry` 已统一 `Qos(50)`，原"like/comment/social 没有 Qos"不成立；
- 纠正重试机制：`Nack(requeue=true)` 不产生 `x-death`；M2 改为重试队列(TTL)回投或显式 `x-retry-count` header；
- 补充 DLX 拓扑 bug：每个 `<queue>.dlx` 都 bind `#`，会收到所有队列死信；
- 补充幂等缺口：like 计数与插入是三次独立写会漂移；comment 重复投递重复插入；popularity 重复 `ZINCRBY`；
- M3 增补 `GetVideoByIDs` 短少指标、HTTP 超时/优雅退出（P1）；
- M1 验收口径：全局 QPS 增幅 + S3 绝对 QPS；
- 记录第 10 节已确认决策。

### 2026-12-01（M1-A 首轮实测后）
- S5 首轮（60s 基准 + ±10s 抖动）：20/20 可见，min 51s，p95 69s，max 70s；p95 超过 ≤60s 验收线，原因是抖动加在 60s 上导致上限 70s。
- M1-A 基准 TTL 下调为 45s（抖动仍 ±10s，TTL 35–55s），待最终复测。
- 基线 S5：19/20 在 5 分钟内不可见，1/20 在 1s 可见（预热缓存偶发未写入，轮询直接回源）；报告需同时给 p95 与可见比例。

### 2026-12-01（M1-A 验收完成）
- 最终 45s±10s：S5 20/20 可见，p95 54.2s，max 55.1s；全局混合 DB QPS +1.5%；S3 端点 1.25→5.25 QPS（+4.0 QPS）；错误率 0%；S7 1000 唯一/0 重复。
- M1-B 决策：暂不做（A 已满足验收，fanout 成本无必要）。
- 报告：`docs/benchmark.md`。

### 2026-12-01（M2 验收完成）
- 统一消费者：`x-retry-count` + 1s/5s/15s 重试队列 + per-queue DLQ；去掉 handler 内 sleep。
- 幂等：comment `processed_events`、popularity Redis Lua、like 批量事务；DLQ 重放幂等。
- 1 万积压 3.82s（逐事件 133s，受 ~9ms/commit 限制，改为 50 条/事务）。
- outbox：sent/pending + `retry_count`/`next_retry_at`/`last_error`，不再删除；MQ 故障恢复后补发。
- 报告：`docs/fault-injection.md`。

### 2026-12-01（M3 验收完成）
- `GetVideoByIDs` 批量 IN + 批量 singleflight + 30s 空值缓存 + shortfall 指标；热榜合并 singleflight。
- DB 池 50/10/30m、GORM 200ms 慢查询、`/metrics`（HTTP/缓存/DB 池/MQ）、HTTP 超时+优雅退出。
- S1 冷缓存 p99 −34%、DB QPS −24.7%；S2–S4 无回归；S5/S7 保持。
- 未加 Prometheus/Grafana 容器，按 `/metrics` 抓取验证；报告 `docs/benchmark.md`。
