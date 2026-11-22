# mq — RabbitMQ 客户端

`packages/mq/` 隔离业务消息与 AMQP 协议。Wire 注入 `*mq.RabbitMQClient`，测试可以注入 `test/testmq`。连接地址取 `rabbitmq.url`，首次发布或订阅时连接；仅写 Outbox 不会连接 broker。

## MQMessage

| 字段 | 说明 |
| --- | --- |
| `ID` | 雪花 ID，映射为 AMQP `MessageId` 与 `message_id` 头；重试时须保留 |
| `Subject` | RabbitMQ routing key，如 `media`、`post` |
| `SendAt` | 计划发送时间，Unix 毫秒；仅 Outbox 按此调度 |
| `Header` | 自定义消息头 |
| `PayLoad` | Protobuf 序列化消息体 |

`NewMQMessage(subject, header, payload)` 序列化并生成雪花 ID；`WithID(id)` 可覆盖 ID，`WithDelay(t)` 后移 `SendAt`。

## MQClient

- `Send(ctx, msg)`：立即发布持久消息，不写 Outbox。检查 `mandatory` 退回与 publisher confirm；超时或连接断开时结果可能未知，重发必须沿用原 ID。RabbitMQ 不按 `MessageId` 去重。
- `SendTX(ctx, msg, tx)`：只在调用方事务中写 `out_box_entries`，后续由 [Poller](../../internal/poller/poller.md) 读取并发布。
- `Subscribe(ctx, group, handle)`：按消费组队列订阅，手动确认，单通道 prefetch 为 1。回调应结算 `Delivery` 或返回结算错误；取消 ctx 后等待返回的 `done` 结束消费。运行期间断线会尝试重新订阅。
- `Close()`：关闭 broker 连接；调用前应停止订阅。

## 拓扑和运维

首次建连声明持久 `rednote.events` topic exchange、四组 quorum queues 及其绑定。`media.#` 绑定媒体组；`post.#` 同时绑定帖子处理、搜索索引、关注流扇出三组。同组实例竞争消费，跨组独立收消息。

每组有四个固定 TTL 重试队列 `<name>.retry.{1000,2000,3000,5000}`，只回原队列；`<name>.dead` 保留畸形或超限消息。`rednote_attempt` 记录应用重试次数，broker 因连接中断而原样重投时不会增加。重试或死信副本确认后才 ACK 原投递。

上线前应为 `.retry.*` quorum queues 配置并验证 RabbitMQ `dead-letter-strategy: at-least-once` 策略；代码已声明 `reject-publish`，但 Compose 不会自动配置该策略。单节点 Compose 不具备故障切换能力。常规队列不保留已 ACK 消息供回放。

运行 `go run ./scripts/mqprobe -config ./config/` 查看就绪消息数/消费者数；在管理界面查看未确认消息数。该探针复用适配层，会幂等声明拓扑。
