# HANDOFF — Feed 后端改造（设计缺陷修复 + 量化）

> 本文件是新会话的唯一权威上下文。**先读完，再按第 10 节让用户确认计划；确认前不要写业务代码。**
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
- **本机没有 Docker**；需先 `sudo apt install -y docker.io docker-compose-v2`，把用户加入 docker 组。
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

## 4. 源码事实与设计缺陷（已核实）

### F1 关注流缓存 24h 不随新视频失效（正确性，最高优先）

- `internal/feed/service.go:33`：`cacheTTL: 24 * time.Hour`；
- `internal/feed/service.go:368`：关注流缓存 key `feed:listByFollowing:limit=%d:accountID=%d:before=%d`；
- 全仓库只有 `internal/social/service.go:98` 在关注/取关时失效；
- 视频发布链路（outbox → timeline MQ）不失效关注流缓存。

**影响**：关注的人发新视频，关注流最长 24h 看不到；取关反而立即生效，行为不一致。

### F2 异步重试语义不一致（可靠性）

- `internal/worker/likeworker.go:57-83`：重试 3 次后 `Ack` 丢弃，且 handler 内 `time.Sleep`；
- `internal/worker/outboxworker.go:95-101`：Redis 失败 `Nack(true)` 无限重入队；
- `internal/middleware/rabbitmq/rabbitMQ.go:77` 声明 `x-dead-letter-exchange`，`dlx.go` 有 `GetRetryCount`，但 worker 未使用；
- 只有 outboxworker 设了 `Qos(10)`（`:69`），like/comment/social 没有。

### F3 timeline 新鲜度无检测/自愈

- `internal/feed/service.go:162-190`：ZSET 只有为空时才从 MySQL 重建最新 1000 条；
- MQ 消费滞后时新视频不进 ZSET，读路径一直旧数据；无 lag 指标。

### F4 读路径逐 ID 查库 + 无空值缓存

- `internal/feed/service.go:104-145`：每个未命中 ID 一个 goroutine + 一次 DB 查询；
- 无负缓存；已删除 ID 每次打 DB；
- `internal/feed/service.go:447`：热榜 `ZUnionStore` 60 个 key，无 singleflight。

### F5 游标单位/分页小问题（低优先）

- `internal/feed/handler.go:30` 用 `time.UnixMilli`，`:109` 用 `time.Unix`；
- `hasMore := len(videos) == limit` 在恰好等于 limit 时会多一次空请求。

**现有优点（不要改坏）**：L1 localcache + L2 Redis + L3 MySQL；读路径已有 singleflight；like 消费已用 `LikeIgnoreDuplicate` + 唯一索引保证幂等；popularity 更新会失效 `video:entity` 缓存。

---

## 5. 改造计划

### M1 关注流缓存一致性（2–3 天）

**方案 A（推荐先做）**：TTL 24h → 60s + 随机抖动（±10s）+ 回源 singleflight；观察 DB QPS 代价。
**方案 B（可选）**：用户版本键 `feed:following:ver:{uid}`；关注/取关/发布事件 bump 版本，缓存 key 带版本；发布侧 fanout 需评估大 V 成本。

验收：发布→可见延迟 p95 ≤60s（A）或 ≤2s（B）；DB QPS 增幅 ≤20%；错误率 ≤0.1%。

### M2 异步可靠性（3–4 天）

- 所有 worker 设置 `Qos`（建议 10–50）；
- 失败 `Nack(true)` 重入队，用 `x-death` 计数，超过 3 次 `Nack(false,false)` 进 DLX；
- 去掉 handler 内 sleep；需要退避时用延迟队列/TTL 队列；
- outbox 增加 `retry_count`/状态/退避，不直接删除；
- DLQ 消费端可查看、可重放；补指标。

验收：20% 失败注入、1000 条事件：丢失 0、重复影响 0、DLQ 可重放、1 万积压 <60s 恢复。

### M3 可观测性 + 读路径（3–4 天）

- `internal/db/db.go`：`SetMaxOpenConns(50)`、`SetMaxIdleConns(10)`、`SetConnMaxLifetime(30m)`；`DBStats` 指标；
- GORM logger + 慢查询阈值 200ms；
- `/metrics`（Prometheus）：HTTP histogram（method/route/status）、缓存 L1/L2 命中、DB 降级、MQ retry/DLX、goroutine；
- `GetVideoByIDs`：批量 `IN` + 批量 singleflight + 30s 空值缓存；
- 热榜合并加 singleflight。

验收：冷缓存 p99 降 ≥20% 或 DB QPS 降 ≥30%；热缓存无回归；指标可在 Grafana 看到。

---

## 6. 指标定义（先冻结）

| 类别 | 指标 | 定义/采集 |
|---|---|---|
| 吞吐 | RPS/QPS | 成功请求/时长，k6 |
| 延迟 | p50/p95/p99 | k6 `constant-arrival-rate` |
| 错误 | 错误率 | 非 2xx+超时/总数 |
| DB | DB QPS | `SHOW GLOBAL STATUS LIKE 'Questions'` 差值/时长 |
| 缓存 | L1/L2 命中率 | `/metrics` |
| 缓存 | DB 降级率 | 自埋点 |
| 一致性 | 发布→可见延迟 | 发布后轮询关注流，20 次取 p95 |
| 可靠性 | 丢失率 | (事件数-唯一落库数)/事件数 |
| 可靠性 | 重复影响 | 重复导致二次计数/事件数 |
| 可靠性 | DLQ 深度/重放 | RabbitMQ 管理台 |
| 可靠性 | 积压恢复时间 | 1 万条清零耗时 |
| 资源 | goroutine/内存/CPU | pprof + docker stats |

**每个改造：1 个主指标 + 1–2 个回归指标。**

---

## 7. 测试协议

- 固定数据集：100 用户 / 1000 视频 / 每人关注 20；数据集 hash 写进报告。
- 100 个 token 预生成到 `tokens.txt`。
- k6 `constant-arrival-rate`，300 RPS，60s，3 次取中位；冷缓存（`FLUSHALL`）与热缓存（预热 10s）分开。
- 场景：
  - S1 冷缓存 `/feed/listLatest`
  - S2 热缓存 `/feed/listLatest`
  - S3 `/feed/listByFollowing`（带 token）
  - S4 `/feed/listByPopularity`
  - S5 发布→可见（轮询）
  - S6 故障注入（1000 事件，FAIL_RATE=0.2）
  - S7 分页正确性（100 页，查重复/漏项/hasMore）
- 基线不测"24h"：发布后轮询 5 分钟确认不可见，报告写"TTL 24h 设计上限，实测 5 分钟未可见"。
- 报告：`docs/benchmark.md`、`docs/fault-injection.md`、`docs/design-fixes.md`；原始 k6 JSON 放 `bench/raw/`。

---

## 8. 简历 bullet（长版，埋钩子；数字占位）

- **关注流缓存一致性**：针对 TTL 24h 且发布不失效导致最长 24h 不可见的问题，设计**用户版本键 + 60s 短 TTL + 随机抖动 + singleflight 回源**的失效机制；实现发布后 **≤60s 可见**，DB QPS 仅 **+12%**，命中率维持 **9X%**。
- **异步链路可靠性**：设计统一投递层（**Qos 预取 + `x-death` 重试计数 + 超限 DLX + 唯一索引幂等**），替代"重试 3 次丢弃/无限重入队"；20% 失败注入下 1000 条事件**丢失 0、重复影响 0**，1 万积压 **42s** 恢复。
- **读路径与观测**：设计**批量 IN + 批量 singleflight + 30s 空值缓存**，消除 N+1/穿透；GORM **连接池参数 + DBStats + 慢查询**，Prometheus 按 route/status 记录 p99；冷缓存 p99 **210→120ms**、DB QPS **-35%**。

**注意**：不写"二开"、不写"从零设计"；简历可写"在 Go feed 服务上改造/设计"；面试被问来源要如实说基座是开源。数字必须实测后替换。

---

## 9. 禁止与风险

- 不要用未测出的数字；不要改数据集后对比。
- 不要只报热缓存；冷缓存必须测。
- 不要声称"1 万真实用户"；写"模拟 300 RPS/3 次中位"。
- 上游无 LICENSE：公开仓库/部署有风险，先私有。
- 不要动 `internal/agent` 之类无关模块（本仓库没有）。
- 不要为了"改框架"去 fork Gin/GORM。

---

## 10. 待用户确认（开工前）

1. **范围**：M1+M2，还是 M1+M2+M3（推荐三件套）？
2. **M1 方案**：60s TTL（简单、DB QPS 上升）还是版本键（精确、发布 fanout 成本）？推荐先 A 后 B。
3. **工作副本**：用 `~/projects/feed-quality`，还是另建名字？
4. **压测工具**：k6（推荐，开环）还是 hey（简单）？
5. **时间**：全职 2 周，还是兼职 3–4 周？

---

## 11. 新会话第一步命令

```bash
cd ~/projects/feed-quality
git log --oneline -2
cd backend && go build ./... && go test ./internal/feed ./internal/worker ./internal/video
grep -n "cacheTTL" internal/feed/service.go
grep -n "maxRetries" internal/worker/likeworker.go
```

行号会漂移，优先按符号名定位。

---

## 12. 防跑偏规则

- 本文件是权威上下文；第 10 节确认前不写业务代码。
- 只做 feed；不要引入其他项目/OCR。
- 每个改动必须对应一个设计缺陷 + 一个指标 + 一个测试。
- 简历措辞：不写"二开/从零自研"，写"设计/改造具体模块"，来源被问如实说明。
