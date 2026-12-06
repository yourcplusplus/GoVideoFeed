# feedsystem_video_go

基于 Go + Vue 3 的短视频 Feed 系统，含账号、视频、点赞、评论、关注、Feed 流、私信、通知，支持 Redis 缓存、RabbitMQ 异步 Worker、分片上传、SSE 实时推送、Docker Compose 部署。

> **本仓库改造（2026-12）**：在开源基座之上完成关注流缓存一致性、异步消息可靠性与读路径优化，并附固定数据集 + k6 的可复现压测。
> 关注流发布可见 P95 54.2s（20/20）；20% 故障注入下 1000 条点赞事件无重复业务影响；1 万条积压恢复 3.82s；冷读 P99 1.22→0.99ms。
> 细节与原始数据见 [`docs/benchmark.md`](docs/benchmark.md)、[`docs/fault-injection.md`](docs/fault-injection.md)、[`docs/design-fixes.md`](docs/design-fixes.md)。

## 目录

- [一分钟讲清项目](#一分钟讲清项目)
- [架构总览](#架构总览)
- [数据模型](#数据模型)
- [核心链路](#核心链路)
- [关键设计索引](#关键设计索引)
- [改造前后对比](#改造前后对比)
- [代码阅读顺序](#代码阅读顺序)
- [学习路线](#学习路线)
- [已知边界](#已知边界)
- [功能](#功能)
- [Docker Compose 一键启动](#docker-compose-一键启动)
- [接口清单](#接口清单)

## 一分钟讲清项目

这是一个 Go + Gin + GORM 的短视频 Feed 系统，API 与 Worker 分进程部署：

- **MySQL** 存业务数据：账号、视频、点赞、评论、关注、标签、私信、通知、Outbox。
- **Redis** 做多级缓存、全局时间线、热榜、分片上传会话、Token 缓存和限流。
- **RabbitMQ** 做点赞/评论/关注/热度的异步化，以及 Outbox 的时间线事件投递。
- **API 进程** 提供 HTTP 接口，同时跑 OutboxPoller、TimelineConsumer、NotificationWorker + SSEHub。
- **Worker 进程** 消费点赞、评论、关注、热度事件，独立伸缩。

我在开源基座上重点改了三块：

1. **关注流缓存一致性**：24h 固定 TTL → 45s ± 10s 抖动 + singleflight + Redis 锁。
2. **异步链路可靠性**：统一消费者 + `x-retry-count` + 分级 TTL 重试队列 + per-queue DLQ + 幂等。
3. **读路径与可观测性**：批量 IN + 负缓存 + singleflight + Prometheus/pprof + 连接池/慢查询。

---

## 架构总览

### 进程模型

```text
┌──────────────────────────────────────────────────────────────────────┐
│                          Vue 3 + Vite 前端 :5173                      │
│  登录 / 视频播放 / 点赞 / 评论 / 关注 / 发布 / 私信 / 通知              │
└───────────────────────────────┬──────────────────────────────────────┘
                                │ HTTP / SSE
        ┌───────────────────────▼────────────────────────┐
        │                API 进程 :8080                   │
        │  Gin Router                                     │
        │   ├─ JWTAuth / SoftJWTAuth                      │
        │   ├─ Redis 限流（INCR + PEXPIRE Lua）            │
        │   ├─ Handler → Service → Repository             │
        │   ├─ L1 go-cache + L2 Redis + L3 MySQL          │
        │   ├─ OutboxPoller（扫 outbox_msgs）              │
        │   ├─ TimelineConsumer（写全局时间线 ZSET）        │
        │   └─ NotificationWorker + SSEHub（实时通知）      │
        └───────┬────────────────┬────────────────┬───────┘
                │                │                │
        ┌───────▼──────┐  ┌──────▼──────┐  ┌──────▼────────────┐
        │   MySQL      │  │   Redis     │  │   RabbitMQ        │
        │   业务表      │  │ 缓存/榜/会话 │  │ topic + retry + DLX│
        └──────────────┘  └─────────────┘  └──────▲────────────┘
                                                   │ 消费
        ┌──────────────────────────────────────────┴────────────┐
        │                  Worker 进程（无 HTTP）               │
        │  LikeWorker（批量 50 / 200ms）                         │
        │  CommentWorker                                         │
        │  SocialWorker                                          │
        │  PopularityWorker                                      │
        └────────────────────────────────────────────────────────┘
```

### 组件职责

| 组件 | 职责 | 关键点 |
|---|---|---|
| **MySQL** | 业务持久化 | 业务表、`outbox_msgs`、`processed_events`；AutoMigrate |
| **Redis** | 缓存 / 时间线 / 热榜 / 限流 / 分片会话 | 可选依赖，连接失败自动降级 |
| **RabbitMQ** | 异步事件总线 | Topic Exchange、TTL 重试队列、per-queue DLQ |
| **API 进程** | 读写接口 + Outbox + Timeline + SSE | 可水平扩展；多实例注意 Outbox 重复投递 |
| **Worker 进程** | 消费点赞/评论/关注/热度 | 独立伸缩；批量事务提交 |

### 模块地图

| 模块 | 目录 | 职责 |
|---|---|---|
| 账号 | `backend/internal/account` | 注册、登录、双 Token、改名、改密、登出、资料 |
| 视频 | `backend/internal/video` | 视频、点赞、评论、标签、分片上传、详情缓存 |
| 关注 | `backend/internal/social` | 关注/取关、粉丝/关注列表、计数 |
| Feed | `backend/internal/feed` | 最新流、关注流、点赞榜、热榜、话题流 |
| 私信 | `backend/internal/message` | 发送私信、按对端查询最近 50 条 |
| 异步 | `backend/internal/worker` | 统一消费者、各 Worker、Outbox、SSE、通知 |
| 中间件 | `backend/internal/middleware` | JWT、Redis、RabbitMQ、限流 |
| 可观测 | `backend/internal/observability` | Prometheus 指标、pprof |

### 请求分层

```text
HTTP Request
  → Gin Router
  → Middleware（JWT / SoftJWT / 限流 / Metrics）
  → Handler（参数绑定、校验、取当前用户）
  → Service（业务决策、缓存策略、MQ 发布）
  → Repository（GORM 查询/写入）
  → MySQL / Redis / RabbitMQ / 本地磁盘
```

依赖没有用 DI 框架，全部在 `backend/internal/http/router.go` 手动装配，读代码从那里入手最快。

---

## 数据模型

```mermaid
erDiagram
    ACCOUNTS ||--o{ VIDEOS : "author"
    ACCOUNTS ||--o{ LIKES : "creates"
    VIDEOS ||--o{ LIKES : "receives"
    ACCOUNTS ||--o{ COMMENTS : "writes"
    VIDEOS ||--o{ COMMENTS : "has"
    ACCOUNTS ||--o{ SOCIALS : "follower"
    ACCOUNTS ||--o{ SOCIALS : "vlogger"
    VIDEOS ||--o{ VIDEO_TAGS : "tagged"
    TAGS ||--o{ VIDEO_TAGS : "contains"
    ACCOUNTS ||--o{ MESSAGES : "sends"
    ACCOUNTS ||--o{ NOTIFICATIONS : "receives"
    VIDEOS ||--o{ OUTBOX_MSGS : "publishes"
```

| 表 | 关键字段 / 索引 | 作用 |
|---|---|---|
| `accounts` | `username` 唯一；`token`、`refresh_token` | 账号与服务端 Token 撤销 |
| `videos` | `author_id`；`create_time`；`(likes_count,id)`；`(popularity,create_time,id)` | 视频主表，索引服务三种 Feed 排序 |
| `likes` | `(video_id, account_id)` 唯一 | 点赞关系，唯一键兜底幂等 |
| `comments` | `video_id`、`author_id`、`created_at` | 评论 |
| `socials` | `(follower_id, vlogger_id)` 唯一 | 关注关系 |
| `tags` / `video_tags` | `name` 唯一；关联表 | `#话题` |
| `messages` | 收发双方、`created_at` | 私信 |
| `notifications` | `recipient_id`、`is_read` | 通知 |
| `outbox_msgs` | `status`、`retry_count`、`next_retry_at` | 本地消息表 |
| `processed_events` | `(event_id, consumer)` 联合主键 | 消费幂等 |

---

## 核心链路

### 1. 登录 / 鉴权 / 撤销

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as Gin API
    participant S as AccountService
    participant DB as MySQL
    participant R as Redis

    C->>A: POST /account/login {username,password}
    A->>S: Login
    S->>DB: FindByUsername
    S->>S: bcrypt.CompareHashAndPassword
    S->>S: GenerateToken(15m) + GenerateRefreshToken(7d)
    S->>DB: UPDATE accounts SET token, refresh_token
    S->>R: SET account:<id> / account:<id>:refresh / refresh:<token>
    A-->>C: {token, refresh_token, account_id}

    C->>A: POST /like/like (Authorization: Bearer token)
    A->>A: JWTAuth → ParseToken（签名 + exp）
    A->>R: GET account:<id>（比对当前 token）
    alt Redis 未命中/故障
        A->>DB: FindByID + 比对 accounts.token
        A->>R: SET account:<id>（自愈回填）
    end
    A->>S: 业务 Handler
```

**设计点**：

- Access Token 15 分钟，Refresh Token 7 天。
- JWT 负责“签名 + 过期”，Redis/MySQL 负责“当前 Token 是否仍有效”，支持登出/改名/改密立即撤销。
- `SoftJWTAuth` 允许匿名读；带了 Token 就必须合法。

**代码**：`backend/internal/account/service.go`、`backend/internal/middleware/jwt/jwt.go`、`backend/internal/auth/jwt.go`

### 2. 发布视频 / Outbox / 时间线

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as API
    participant DB as MySQL
    participant P as OutboxPoller
    participant MQ as RabbitMQ
    participant T as TimelineConsumer
    participant R as Redis

    C->>A: POST /video/publish
    A->>DB: BEGIN; INSERT videos; INSERT outbox_msgs(pending); INSERT tags; COMMIT
    A-->>C: 200

    loop 每 1s
        P->>DB: SELECT pending LIMIT 100
        P->>MQ: publish video.timeline.events
        alt 成功
            P->>DB: UPDATE outbox_msgs SET status='sent'
        else 失败
            P->>DB: retry_count++; next_retry_at=指数退避; last_error
        end
    end

    MQ->>T: video.timeline.publish
    T->>R: ZADD feed:global_timeline score=createTime
    T->>R: ZREMRANGEBYRANK 保留最近 1000 条
```

**设计点**：

- 双写不一致：事务保证“视频 + Outbox + 标签”同生共死。
- Outbox 保证 at-least-once；消费端 `ZADD` 天然幂等。
- 成功后 `status=sent`，失败按指数退避重试，不直接删除。

**代码**：`backend/internal/video/video_service.go`、`backend/internal/worker/outboxworker.go`

### 3. Feed 读链路

```mermaid
flowchart TD
    A["POST /feed/listLatest"] --> B{"Redis 可用?"}
    B -- 否 --> C["MySQL ListLatest"]
    B -- 是 --> D{"ZSET 为空?"}
    D -- 是 --> E["singleflight 从 MySQL 重建 1000 条"]
    E --> A
    D -- 否 --> F{"游标 <= 最老 score?"}
    F -- 是 --> G["冷数据：MySQL 查询（不回写 ZSET）"]
    F -- 否 --> H["热数据：ZREVRANGEBYSCORE"]
    H --> I["GetVideoByIDs"]
    I --> J{"L1 命中?"}
    J -- 是 --> K["返回"]
    J -- 否 --> L{"L2 MGET 命中?"}
    L -- 是 --> K
    L -- 否 --> M["L3 MySQL 批量 IN + singleflight + 30s 负缓存"]
    M --> K
    G --> N["buildFeedVideos：批量查 is_liked"]
    K --> N
    N --> O["返回 video_list + next_time + has_more"]
```

**五条 Feed 的差异**：

| 接口 | 数据来源 | 分页方式 | 缓存 |
|---|---|---|---|
| `/feed/listLatest` | Redis ZSET 热 + MySQL 冷 | `create_time` 毫秒游标 | 视频实体 L1/L2/L3 |
| `/feed/listLikesCount` | MySQL | `(likes_count, id)` 复合游标 | 无 |
| `/feed/listByPopularity` | Redis 分钟窗 + 60 窗快照 | `as_of + offset` | 快照 TTL 2m |
| `/feed/listByFollowing` | MySQL 关注子查询 | `create_time` 秒游标 | 45s ± 10s + singleflight |
| `/feed/listByTag` | MySQL JOIN | `limit` | 无 |

**代码**：`backend/internal/feed/service.go`、`backend/internal/feed/repo.go`

### 4. 关注流缓存（M1 改造）

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant F as FeedService
    participant R as Redis
    participant DB as MySQL

    C->>F: POST /feed/listByFollowing
    F->>R: GET feed:listByFollowing:limit=..:accountID=..:before=..
    alt 命中
        R-->>F: cached response
        F-->>C: 直接返回
    else 未命中
        F->>F: singleflight.Do(cacheKey)
        F->>R: SETNX lock:cacheKey（2s，尽力）
        F->>DB: SELECT videos WHERE author_id IN (关注列表)
        F->>R: SET cache TTL 45s ± 10s
        F-->>C: 返回并回填
    end
```

**为什么是 45s**：

- 原实现 TTL 24h，发布视频不失效缓存，最长 24h 看不到。
- 先试 60s ± 10s，实测 p95=69.2s，超过 60s 验收线，下调到 45s。
- 抖动避免同一批 key 集中过期；singleflight + Redis 锁防止击穿。

**代码**：`backend/internal/feed/service.go`（`fillFollowingFeedCache`、`followingCacheTTLWithJitter`）

### 5. 点赞 / 评论异步链路

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as API
    participant MQ as RabbitMQ
    participant LW as LikeWorker
    participant PW as PopularityWorker
    participant DB as MySQL
    participant R as Redis

    C->>A: POST /like/like
    A->>DB: 视频存在? 已点赞?
    A->>MQ: like.events / like.like
    A->>MQ: video.popularity.events / +1
    alt 两个事件都发布成功
        A-->>C: 200
    else 任一发布失败
        A->>DB: 降级事务：INSERT like + 计数 +1
        A->>R: 降级 ZINCRBY + 失效视频缓存
        A-->>C: 200
    end

    MQ->>LW: 批量消费 50 条 / 200ms
    LW->>DB: ApplyLikesBatch（预查询 + 批量插入 + CASE 聚合）
    MQ->>PW: 消费热度事件
    PW->>R: Lua SETNX event_id + ZINCRBY + EXPIRE
```

**幂等设计**：

| 场景 | 手段 |
|---|---|
| 点赞重复 | `(video_id, account_id)` 唯一索引 + 批量预查询 |
| 评论重复 | `processed_events` + `CreateCommentOnce` 同一事务 |
| 热度重复 | Redis Lua `SETNX event_id + ZINCRBY + EXPIRE` |
| 关注重复 | 唯一索引 + 先查后写 |

**代码**：`backend/internal/video/like_service.go`、`backend/internal/video/like_repo.go`、`backend/internal/worker/likeworker.go`、`backend/internal/worker/commentworker.go`、`backend/internal/worker/popularityworker.go`

### 6. 通知 / SSE

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as API / SSEHub
    participant MQ as RabbitMQ
    participant N as NotificationWorker
    participant DB as MySQL

    C->>A: GET /notification/stream?token=...
    A->>A: SSERequireAuth → ParseToken
    A->>A: Subscribe(userID) → chan
    MQ->>N: like.like / comment.publish / social.follow
    N->>DB: INSERT notifications
    N->>A: Push(recipientID, notification)
    A-->>C: data: {...}
    Note over A,C: 30s keepalive
```

**代码**：`backend/internal/worker/ssehub.go`、`backend/internal/worker/notificationworker.go`

---

## 关键设计索引

| 主题 | 设计 | 代码入口 |
|---|---|---|
| 双 Token | access 15m + refresh 7d；服务端 allowlist 撤销 | `account/service.go`、`middleware/jwt/jwt.go` |
| 软鉴权 | 匿名可读；带 Token 必须合法 | `middleware/jwt/jwt.go` |
| 限流 | Redis `INCR + PEXPIRE` Lua | `middleware/ratelimit/ratelimit.go` |
| 全局时间线 | ZSET + 冷热分离 + singleflight | `feed/service.go` |
| 关注流缓存 | 45s ± 10s + singleflight + Redis 锁 | `feed/service.go` |
| 热榜 | 分钟窗口 ZSET + 60 窗 `ZUNIONSTORE` 快照 | `feed/service.go` |
| 三级缓存 | L1 go-cache / L2 Redis MGET / L3 MySQL 批量 IN + 负缓存 | `feed/service.go` |
| 点赞异步 | MQ + 降级直写 + 批量事务 | `video/like_service.go`、`worker/likeworker.go` |
| 消费幂等 | 唯一索引 + `processed_events` + Redis Lua | `like_repo.go`、`comment_repo.go`、`popularity_cache.go` |
| 重试/DLX | `x-retry-count` + 1s/5s/15s TTL 重试队列 + per-queue DLQ | `middleware/rabbitmq/dlx.go`、`worker/consumer.go` |
| Outbox | 本地消息表 + 轮询 + 指数退避 | `video_service.go`、`outboxworker.go` |
| 分片上传 | Redis 会话 + 分片 MD5 + 合并 | `video/chunk_handler.go` |
| SSE | 进程内 Hub + 30s keepalive | `worker/ssehub.go` |
| 可观测 | Prometheus `/metrics` + pprof + 慢查询 + 连接池 | `observability/`、`db/db.go` |

---

## 改造前后对比

| 问题 | 基线 | 改造 | 结果 |
|---|---|---|---|
| **关注流缓存 24h 不失效** | TTL 24h；只有关注/取关失效，发布不失效 | 45s ± 10s + singleflight + Redis 锁 | 20/20 可见，p95 54.2s；全局 DB QPS +1.5% |
| **异步重试/DLX/幂等** | 重试 3 次 Ack 丢弃；`Nack(true)` 无限重入队；DLX 串信 | 统一消费者 + `x-retry-count` + 分级 TTL 重试 + per-queue DLQ + 幂等 | 20% 注入下 1000 事件 0 丢失/0 重复影响；10k 积压 3.82s |
| **读路径 N+1** | 每个未命中 ID 一个 goroutine + 一次查询；无负缓存 | 批量 IN + singleflight + 30s 负缓存 + 热榜 singleflight | p99 1.22→0.99ms；DB QPS 1.70→1.28（−24.7%） |

> 口径：单机、合成数据集（100 用户 / 1000 视频 / 每人关注 20）、k6 300 RPS × 60s × 3 次中位。详见 `docs/benchmark.md` 与 `docs/fault-injection.md`。

---

## 代码阅读顺序

按“先骨架、再链路、最后改造”的顺序：

1. `backend/cmd/main.go`、`backend/cmd/worker/main.go`：两个进程怎么启动。
2. `backend/internal/http/router.go`：所有路由、依赖怎么装配。
3. `backend/internal/feed/service.go`：Feed 读链路、三级缓存、M1/M3。
4. `backend/internal/worker/consumer.go`、`backend/internal/middleware/rabbitmq/dlx.go`：M2 的核心。
5. `backend/internal/video/like_service.go`、`like_repo.go`：点赞降级与批量事务。
6. `backend/internal/video/video_service.go`、`backend/internal/worker/outboxworker.go`：发布与 Outbox。
7. `backend/internal/account/service.go`、`backend/internal/middleware/jwt/jwt.go`：双 Token 与撤销。
8. `backend/internal/video/chunk_handler.go`：分片上传与断点续传。
9. `backend/internal/worker/ssehub.go`：通知与 SSE。
10. `backend/internal/observability/metrics.go`、`backend/internal/db/db.go`：指标与连接池。

---

## 学习路线

| 阶段 | 目标 | 材料 |
|---|---|---|
| 1. 跑起来 | 能本地启动 API/Worker/前端 | 本文「本地开发」「Docker Compose」 |
| 2. 看架构 | 能画进程图、模块图、数据模型 | 本文「架构总览」「数据模型」 |
| 3. 走链路 | 能脱稿讲 6 条核心链路 | 本文「核心链路」+ 源码 |
| 4. 挖改造 | 能讲清 M1/M2/M3 的问题、方案、取舍 | `docs/design-fixes.md` |
| 5. 看数字 | 能解释指标口径与 caveat | `docs/benchmark.md`、`docs/fault-injection.md` |
| 6. 自测 | 能扛 3–5 层追问 | 下面的「自测题」 |

### 自测题

1. 为什么发布视频需要 Outbox，而不是直接发 MQ？
2. 关注流为什么用 45s TTL，而不是发布时主动删缓存？如果要 2s 可见怎么改？
3. singleflight 和 Redis 锁分别解决什么？只留一个会怎样？
4. 消息丢失/重复/顺序/积压分别怎么处理？
5. 点赞的 `likes_count` 在重复投递下为什么不会多加？
6. `GetVideoByIDs` 的 L1/L2/L3 分别是什么？负缓存解决什么？
7. 热榜为什么要 `as_of` 快照？直接对滚动窗口分页会怎样？
8. `listLatest` 和 `listLikesCount` 的游标有什么区别？同一时间戳会不会漏？
9. 登出后旧 JWT 为什么立即失效？Redis 删除失败会怎样？
10. 如果流量扩大 100 倍，哪里先崩？你怎么改？

---

## 已知边界

> 编号（F1–F5）对应 [`docs/design-fixes.md`](docs/design-fixes.md) 中的缺陷列表。

- **F3 未做**：时间线新鲜度检测/自愈（MQ 消费滞后时 ZSET 不会自动补齐）。
- **F5 未做**：`listLatest` 用毫秒游标，`listByFollowing` 用秒游标；`hasMore` 在恰好等于 limit 时可能多一次空请求。
- **Refresh Token**：没有 rotation；明文存 DB/Redis；DB 无过期时间，Redis 过期后兜底扫描仍可能接受；`/account/refresh` 没有限流。
- **通知 Worker**：仍是旧的 sleep-retry + 重试 3 次 Ack 丢弃，没有接入统一消费者。
- **计数对账**：点赞数/热度没有定期对账任务，极端情况下需要人工校正。
- **Outbox**：多实例可能重复投递；`sent` 记录不清理；没有最大重试上限/告警。
- **观测**：只有 `/metrics`，没有 Prometheus/Grafana 容器、Tracing、日志聚合。
- **测试**：单测少；本机 `CGO_ENABLED=0` 且无 gcc，`-race` 未在本地跑。
- **存储**：本地磁盘 + 静态路由，多实例需要共享存储/对象存储；绝对 URL 直接落库，域名迁移会失效；`publish` 不校验 URL 来源。
- **SSE**：Hub 在进程内，多实例需要 Redis Pub/Sub 或网关广播。

---

## 更完整的视频 Feed 流系统项目

[LeoninCS/GCFeed](https://github.com/LeoninCS/GCFeed) 是更为全面完整的视频 Feed 流系统项目，覆盖更丰富的业务能力与工程实践。

## 功能

| 模块 | 功能 |
|------|------|
| 账号 | 注册、登录、Refresh Token、改名、改密、登出、头像上传、个人简介、主页统计 |
| 视频 | 普通上传、5MB 分片上传、断点续传、封面上传、发布、作者作品、详情缓存、#话题标签 |
| 点赞 | 点赞、取消点赞、是否已赞、已赞列表、RabbitMQ 异步落库、热度更新、SSE 通知 |
| 评论 | 发布、删除、列表、@username 提及通知、RabbitMQ 异步落库、热度更新 |
| 关注 | 关注、取关、粉丝列表、关注列表、粉丝/关注计数、SSE 通知 |
| Feed | 推荐流、关注流、点赞榜、热榜、话题流、冷热分离、游标分页、短视频沉浸播放 |
| 私信 | 发送私信、按对端用户查看最近 50 条会话 |
| 通知 | 点赞/评论/关注事件通知、提及通知、SSE 实时推送、通知列表、未读计数、已读标记 |
| 工程 | Docker Compose、`start.sh`、API/Worker 拆分运行、限流、pprof、健康检查 |

## Docker Compose 一键启动

```bash
docker compose up -d --build
```

访问：
- 前端：`http://localhost:5173`
- 后端 API：`http://localhost:8080`
- RabbitMQ 管理台：`http://localhost:15672`（`admin` / `password123`）

Docker Compose 会读取 `.env`，缺省使用 `feedsystem-dev-secret-key`。生产环境请修改 `JWT_SECRET`。

## 脚本启动

```bash
./start.sh
```

`start.sh` 默认启动 RabbitMQ、Redis、后端 API、Worker 与前端。常用开关：

```bash
START_FRONTEND=0 ./start.sh       # API + Worker
START_WORKER=0 ./start.sh         # API + 前端
STOP_DOCKER=1 ./start.sh          # 退出时停止脚本拉起的 compose 服务
CONFIG_PATH=configs/config.yaml ./start.sh
```

## 本地开发

```bash
# 启动依赖
docker compose up -d mysql redis rabbitmq

# 后端
cd backend
CONFIG_PATH=configs/config.compose-local.yaml go run ./cmd

# Worker
CONFIG_PATH=configs/config.compose-local.yaml go run ./cmd/worker

# 前端
cd frontend
npm install && npm run dev
```

## CI

GitHub Actions 配置位于 `.github/workflows/ci.yml`，在 Pull Request 以及推送到 `main`、`master` 时运行。

- 后端：Go 1.24.x，执行 `go mod download`、`go vet ./...`、`go test -race -count=1 ./...`
- 前端：Node.js 22，执行 `npm ci`、`npm run build`

## 接口清单

### 账号 `/account`
| 方法 | 路径 | 鉴权 | 说明 |
|------|------|------|------|
| POST | `/register` | 否 | 注册（限流 5次/时/IP） |
| POST | `/login` | 否 | 登录，返回 access_token + refresh_token |
| POST | `/refresh` | 否 | 刷新 access_token（用 refresh_token） |
| POST | `/changePassword` | 否 | 改密码（需旧密码） |
| POST | `/findByID` | 否 | 按 ID 查用户 |
| POST | `/findByUsername` | 否 | 按用户名查 |
| POST | `/getProfile` | 否 | 用户主页（视频数/获赞/粉丝数） |
| POST | `/logout` | JWT | 登出（同时失效双 token） |
| POST | `/rename` | JWT | 改名 |
| POST | `/uploadAvatar` | JWT | 上传头像（jpg/png/webp，≤10MB） |
| POST | `/updateProfile` | JWT | 更新简介/头像 |

### 视频 `/video`
| 方法 | 路径 | 鉴权 | 说明 |
|------|------|------|------|
| POST | `/publish` | JWT | 发布视频（自动提取 #话题） |
| POST | `/uploadVideo` | JWT | 上传视频文件（mp4，≤200MB） |
| POST | `/uploadCover` | JWT | 上传封面（jpg/png/webp，≤10MB） |
| POST | `/chunk/init` | JWT | 初始化分片上传（文件 MD5、大小、分片数） |
| POST | `/chunk/upload` | JWT | 上传单个分片（multipart，含分片 MD5 校验） |
| POST | `/chunk/status` | JWT | 查询已上传分片 |
| POST | `/chunk/complete` | JWT | 合并分片并返回 play_url |
| POST | `/listByAuthorID` | 否 | 按作者查视频 |
| POST | `/getDetail` | 否 | 视频详情缓存 |

### 点赞 `/like`
| 方法 | 路径 | 鉴权 | 说明 |
|------|------|------|------|
| POST | `/like` | JWT | 点赞 |
| POST | `/unlike` | JWT | 取消点赞 |
| POST | `/isLiked` | JWT | 是否已赞 |
| POST | `/listMyLikedVideos` | JWT | 我赞过的视频 |

### 评论 `/comment`
| 方法 | 路径 | 鉴权 | 说明 |
|------|------|------|------|
| POST | `/listAll` | 否 | 评论列表（分页200，按时间升序） |
| POST | `/publish` | JWT | 发布评论（支持 @username 提及） |
| POST | `/delete` | JWT | 删除评论 |

### 关注 `/social`
| 方法 | 路径 | 鉴权 | 说明 |
|------|------|------|------|
| POST | `/follow` | JWT | 关注 |
| POST | `/unfollow` | JWT | 取关 |
| POST | `/getAllFollowers` | JWT | 粉丝列表（含粉丝数） |
| POST | `/getAllVloggers` | JWT | 关注列表（含关注数） |
| POST | `/getCounts` | JWT | 粉丝/关注计数 |

### Feed `/feed`
| 方法 | 路径 | 鉴权 | 说明 |
|------|------|------|------|
| POST | `/listLatest` | 软鉴权 | 最新视频（游标分页） |
| POST | `/listLikesCount` | 软鉴权 | 点赞排行（复合游标） |
| POST | `/listByPopularity` | 软鉴权 | 热度榜（快照分页） |
| POST | `/listByFollowing` | JWT | 关注流 |
| POST | `/listByTag` | 软鉴权 | 按 #话题 浏览 |

### 通知 `/notification`
| 方法 | 路径 | 鉴权 | 说明 |
|------|------|------|------|
| GET | `/stream?token=<access_token>` | 是 | SSE 实时推送，也支持 `Authorization: Bearer <token>` |
| POST | `/list` | 是 | 最近 50 条通知 |
| POST | `/markRead` | 是 | 标记已读；传 `id` 标记单条，省略 `id` 标记全部 |
| POST | `/unreadCount` | 是 | 未读计数 |

### 私信 `/message`
| 方法 | 路径 | 鉴权 | 说明 |
|------|------|------|------|
| POST | `/send` | JWT | 发送私信 |
| POST | `/list` | JWT | 对话列表 |

## 环境变量

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `JWT_SECRET` | `feedsystem-dev-secret-key` | JWT 签名密钥，生产须改 |
| `SERVER_PORT` | `8080` | 后端监听端口 |
| `MYSQL_HOST` / `MYSQL_PORT` | 配置文件值 | MySQL 地址 |
| `MYSQL_USER` / `MYSQL_PASSWORD` | 配置文件值 | MySQL 账号密码 |
| `MYSQL_ROOT_PASSWORD` | `123456` | MySQL root 密码 |
| `MYSQL_DATABASE` | `feedsystem` | MySQL 数据库名 |
| `REDIS_HOST` / `REDIS_PORT` | 配置文件值 | Redis 地址 |
| `REDIS_PASSWORD` | `123456` | Redis 密码 |
| `REDIS_DB` | `0` | Redis DB |
| `RABBITMQ_HOST` / `RABBITMQ_PORT` | 配置文件值 | RabbitMQ 地址 |
| `RABBITMQ_USER` / `RABBITMQ_PASS` | `admin` / `password123` | RabbitMQ 账号 |

详见 `.env.example`。

## 运维与可观测性

- `GET /healthz` 返回后端健康状态。
- 本地配置默认开启 pprof：API `localhost:6060`，Worker `localhost:6061`。
- 上传文件写入 `backend/.run/uploads`；Docker 环境挂载到 `backend_uploads` volume。
- Redis 用于 Token 缓存、视频实体缓存、Feed 时间线、热榜窗口、分片上传会话。
- RabbitMQ Topic Exchange 覆盖点赞、评论、关注、热度、视频时间线事件，并配置 DLX。
