# poller — 后台轮询作业

代码：`internal/poller/`，进程：`cmd/poller`。常驻轮询类后台作业的统一归属：

- `OutBoxPoller`（poller.go）：outbox → NATS JetStream；
- `RedisPoller`（redis_poller.go）：浏览计数刷回（Redis → posts.view_count）。

## OutBoxPoller

## 结构

`OutBoxPoller` 持有 `*gorm.DB`、`*mq.JetStreamClient`、`OutBoxRepository`，以及可配置的 `workers` / `interval` / `batchSize` / `publishTimeout` / `wake_disabled`；另有唤醒通路字段 `notifyURL`（LISTEN 专用连接串）与 `wakeChans`（每 worker 一个 cap=1 唤醒信号槽）。

生命周期：
- `Start()` — 启动 `workers` 个 worker goroutine；唤醒启用时再起一个 `listenLoop` 常驻监听协程。
- `Close()` — 取消 context → 停 ticker → 等待 worker 收尾（监听协程随 context 退出）。

## 工作循环（Work / drain）

每个 worker 在 **ticker 到期或 NOTIFY 唤醒**（`wake`）时执行一轮 `drain`：

1. 在**单事务**内 `Poll` 拉取一批到期待发消息（`send_at < now`、`status = PENDING`、`retry_count < MaxRetry`，行锁 `FOR UPDATE SKIP LOCKED`）。
2. `dispatch` 并发发送这批消息。
3. 对失败项 `AddEntryRetryCount`（累加重试），对成功项 `SetEntryStatusDone`（置 `DONE`）。
4. 事务提交，保证状态更新与发送结果一致。

## 唤醒通路（LISTEN/NOTIFY，notify.go）

把「定时问」改成「有事叫醒」：`sql/011_outbox_notify_trigger.sql` 在 `out_box_entries` 上挂
AFTER INSERT 触发器，插入即 `pg_notify('outbox')`；`listenLoop` 用**专用 pgx 连接**（LISTEN 是会话级的，
不能走 GORM 池）`LISTEN outbox`，收到通知即广播唤醒全部 worker。发布时延从平均 `interval/2`（~250ms）
压到毫秒级（实测 ~5ms）。

**语义边界（关键）**：通知是易失的（断连/无监听即丢）且在**事务提交时才投递**（回滚不发，天然对齐
outbox 语义）——它只当“唤醒闹钟”，**不承载任何正确性**：事实来源永远是 `out_box_entries` 表，
丢通知由 ticker 兜底轮询，最坏情况退化为纯轮询（现状）。其他细节：

- 同事务内同频道重复通知由 PG 自动合并；wake 槽 cap=1 二次合并——突发插入不风暴
- 断线指数退避重连（1s→30s）并重新 LISTEN，重连窗口靠 ticker 兜底
- `send_at` 未到的延迟消息不经唤醒，仍由 ticker 在到期时发出（语义不变）
- `poller.wake_disabled: true` 为运维 kill-switch：不起监听，行为与纯轮询逐项一致
- 排障锚点：唤醒没生效先看 `outbox notify listener ready` 日志在不在；不在查连接/触发器
  （触发器随 `sql/*.sql` 由 `go run ./scripts/dbinit` 重建模板库生效）

**为何用 LISTEN/NOTIFY 而非 CDC**（Debezium/pglogrepl）：CDC 同样只省这 ~250ms（时延大头是审核 API
1~3s），却要付复制 slot 运维（不消费会撑爆 WAL 磁盘）、`wal_level=logical` 配置与 schema 演进成本。
当出现以下需求时再评估 CDC：明确的亚秒级端到端 SLA、同一 outbox 变更扇出多个下游、跨服务数据同步。

## 发送（sendMsg / dispatch）

- `sendMsg` 把 outbox 条目还原为 NATS 消息：消息头带 `trace_id` / `send_at` / `message_id`，并合并自定义 `Header`。
- 使用 `PublishMsgAsync` 异步发布，**必须等待 ack future 的真实结果**，不因 ctx 超时提前返回（避免误判发送失败导致重复投递）。
- `dispatch` 用 goroutine 并发发送整批，收集成功/失败 ID；`ctx` 设置 `publishTimeout` 超时。
- 已取消的 context（关闭/超时）不再发出新消息，避免关闭期间产生 in-flight 消息。

## 可靠性要点

| 机制 | 作用 |
| --- | --- |
| Outbox 与业务同事务 | 本地事务成功 ⇔ 消息必定入发件箱 |
| `FOR UPDATE SKIP LOCKED` | 多 worker/多实例并发拉取不冲突 |
| ack future 阻塞等待 | 不重复投递 |
| `retry_count` + 部分索引 | 失败可重试，热路径高效 |
| NOTIFY 唤醒 + ticker 兜底 | 低时延 + 丢通知无损正确性 |

消息体为 protobuf 序列化的 `MediaMessage` 等，投递到 `media` 流后由 [consumer](../consumer/consumer.md) 消费。

## RedisPoller（浏览计数刷回：Redis → posts.view_count）

`RedisPoller` 定时把 Redis 累积的浏览增量原子取走后批量写回 `posts.view_count`（PV 近似，口径见 [packages/cache/cache.md](../../packages/cache/cache.md)）：

- **生命周期**：`Run(ctx)` 阻塞 ticker 循环；ctx 取消即尽力冲刷残留后退出。刷回统一用脱离循环取消的短超时上下文（10s）——关停瞬间在途批次照常完成，不因取消而丢弃。
- **单轮刷回（flushOnce）**：`Cache.TakePostViewDeltas` 取走增量（GETDEL，取走在前）→ 逐帖 `Repo.IncPostViewCount` 写库。
- **只丢不重**：取走失败增量留在 Redis 下轮再试（不丢）；写库失败丢弃不回填（回填有双计风险，宁丢不重）；帖子不存在（RowsAffected=0）丢弃。
- **配置**：`config.post.view_flush_interval`（默认 30s）。
