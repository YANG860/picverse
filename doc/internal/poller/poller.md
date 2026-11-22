# poller — 后台轮询作业

代码：`internal/poller/`，进程：`cmd/poller`。常驻轮询类后台作业的统一归属：

- `OutBoxPoller`（poller.go）：outbox → RabbitMQ；
- `RedisPoller`（redis_poller.go）：浏览计数刷回（Redis → posts.view_count）。

## OutBoxPoller

## 结构

`OutBoxPoller` 持有 `*gorm.DB`、`mq.MQClient`、`OutBoxRepository`，以及可配置的 `workers` / `interval` / `batchSize` / `publishTimeout`。

生命周期：
- `Start()` — 启动 `workers` 个 worker goroutine。
- `Close()` — 取消 context → 停 ticker → 等待 worker 收尾。

## 工作循环（Work / drain）

每个 worker 在 **ticker 到期**时执行一轮 `drain`：

1. 在**单事务**内 `Poll` 拉取一批到期待发消息（`send_at < now`、`status = PENDING`、`retry_count < MaxRetry`，行锁 `FOR UPDATE SKIP LOCKED`）。
2. `dispatch` 并发发送这批消息。
3. 对失败项 `AddEntryRetryCount`（累加重试），对成功项 `SetEntryStatusDone`（置 `DONE`）。
4. 提交 Outbox 状态；收到发布确认后提交失败仍可能导致重发。

> 出箱投递由 ticker 轮询驱动（无唤醒通路），消息投递时延为 `interval` 量级。

## 发送（sendMsg / dispatch）

- `sendMsg` 恢复原始 ID、路由键、消息头和 Protobuf 消息体，通过 `MQClient.Send` 发布。
- 只有 publisher confirm 成功且无 `mandatory` 退回才标记 `DONE`；超时或断线时发布结果可能未知。
- `dispatch` 并发处理整批；适配层限制 AMQP 发布并发。整体仍受 `publishTimeout` 约束。

## 可靠性要点

| 机制 | 作用 |
| --- | --- |
| Outbox 与业务同事务 | 本地事务成功 ⇔ 消息必定入发件箱 |
| `FOR UPDATE SKIP LOCKED` | 多 worker/多实例并发拉取不冲突 |
| publisher confirm + 退回检查 | 不把 broker 拒绝或无路由的发布标为完成 |
| 原消息 ID + 消费端幂等 | 允许发布结果未知时重发 |
| `retry_count` + 索引 | 未超过上限的失败项可以重试；达到上限后待人工核对 |

消息按 `media` / `post` 路由到各 [消费组](../consumer/consumer.md)。

## RedisPoller（浏览计数刷回：Redis → posts.view_count）

`RedisPoller` 定时把 Redis 累积的浏览增量原子取走后批量写回 `posts.view_count`（PV 近似，口径见 [packages/cache/cache.md](../../packages/cache/cache.md)）：

- **生命周期**：`Run(ctx)` 阻塞 ticker 循环；ctx 取消即尽力冲刷残留后退出。刷回统一用脱离循环取消的短超时上下文（10s）——关停瞬间在途批次照常完成，不因取消而丢弃。
- **单轮刷回（flushOnce）**：`Cache.TakePostViewDeltas` 取走增量（GETDEL，取走在前）→ 逐帖 `Repo.IncPostViewCount` 写库。
- **只丢不重**：取走失败增量留在 Redis 下轮再试（不丢）；写库失败丢弃不回填（回填有双计风险，宁丢不重）；帖子不存在（RowsAffected=0）丢弃。
- **配置**：`config.post.view_flush_interval`（默认 30s）。
