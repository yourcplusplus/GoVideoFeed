# Fault injection — M2 异步可靠性

日期：2026-12-01
数据集 hash：`9cab849bcd1db3761dd2a8c96262a636e0f6de9ced56459130dfe83ac4f301f5`
改造：统一消费者（`x-retry-count` + 分级 TTL 重试队列 + per-queue DLQ）、`processed_events`/Redis Lua 幂等、like 批量事务、outbox 状态+退避。

## 注入方式

- worker 启动时设置 `FAIL_RATE=0.2`，统一消费者在 handler 执行前按概率返回瞬时错误。
- 失败消息：1s → 5s → 15s 三级重试队列；超过 3 次或永久错误进 `<queue>.dlx`。
- 重放：`go run ./cmd/dlq -queue <queue>.dlx -replay`，重放时 worker 用 `FAIL_RATE=0`。
- 发送工具：`go run ./bench/loadgen -mode like|comment|popularity -count N -dup K`。
  `-dup` 用同一 `event_id` 重复投递，用于验证重复影响。

## 结果

| 场景 | 唯一事件 | 实际消息 | 注入 | 结果 | 计数增量 | DLQ | 重放后 |
|---|---|---|---|---|---|---|---|
| like | 1000 | 2000 | 20% | 1000 likes 行 | likes_count +1000，popularity +1000 | 2 | 计数不变，DLQ 0 |
| comment | 100 | 200 | 20% | 100 comments + 100 processed_events | popularity +100 | 0 | — |
| popularity | 100 | 200 | 20% | 100 个 event 去重 key | Redis 热榜 +100 | 0 | — |
| 1 万积压 | 10000 | 10000 | 0% | 10000 likes 行 | likes_count +10000，popularity +10000 | 0 | — |
| API like→unlike | 各 1 | — | 0% | likes 1→0 | likes_count +1→回退 | 0 | — |

补充：
- 20% 注入下每个事件最多 4 次处理机会，理论残余进 DLQ 概率 `0.2^4 = 0.16%`；1000 事件观察到 2 条，符合预期。
- 2 条 DLQ 重放后计数保持在 1000 / +1000，说明重复事件被唯一索引与批量预查询过滤。
- like 批量消费者按 50 条/事务提交；同一批内遇到 unlike 会先 flush，保证 like/unlike 相对顺序。
- comment 的 `processed_events` 与评论、popularity 在同一事务；重复 `event_id` 直接跳过。
- popularity 用 Redis Lua 原子完成“SETNX 去重 + ZINCRBY + EXPIRE”，重复事件不计分。

## 1 万积压恢复

| 版本 | 耗时 | 说明 |
|---|---|---|
| 逐事件事务 | 133s | 每次提交 fsync ~9ms（200 次提交实测 1.8s），无法达标 |
| 批量事务（50/批） | **3.82s** | 10k likes 全部落库，计数精确，队列清零 |

批量实现：`LikeRepository.ApplyLikesBatch` 先批量查已有 pair，再 `CreateInBatches` 插新 like，最后用一条 `CASE id ...` UPDATE 聚合 `likes_count`/`popularity`，整批一次提交。

## Outbox

| 步骤 | 结果 |
|---|---|
| 正常发布 | `status=sent`，`retry_count=0`，timeline ZSET 写入 |
| 停 RabbitMQ 后发布 | `status=pending`，`retry_count` 2→4，`last_error=channel/connection is not open`，记录未删除 |
| 恢复 RabbitMQ + 重启 API | 行转为 `status=sent`，`last_error` 清空，timeline 只出现一次（`ZAdd` 幂等） |

## DLQ 工具

```bash
go run ./cmd/dlq -queue like.events.dlx -list -limit 20
go run ./cmd/dlq -queue like.events.dlx -replay -limit 1000
```

消息头保留 `x-retry-count`、`x-original-exchange`、`x-original-routing-key`、`x-dlq-reason`，可直接定位原始投递位置。

## Caveats

- 单机、单 worker、MySQL/Redis/RabbitMQ 同机容器；数字仅代表该环境。
- 本机 `CGO_ENABLED=0` 且无 gcc，单测未跑 `-race`。
- `FAIL_RATE` 是测试钩子，默认关闭，生产不得设置。
- 1 万积压测试的吞吐依赖批量大小 50（与 worker `Qos(50)` 对齐）；调大 Qos 可继续提升。
- outbox 恢复测试中重启了 API，因为现有 AMQP 连接没有自动重连；这是后续可改进项，不在 M2 验收内。
