# consumer — 消息消费者

代码：`internal/consumer/`（`consumer.go` 基座、`media_consumer.go`、`post_consumer.go`、
`discover_index_consumer.go`、`fanout_consumer.go`、`utils.go`）。
进程装配：`cmd/consumer`（Media + Post）、`cmd/discover`（DiscoverIndex + Fanout）。

四个消费组分别使用 RabbitMQ 队列，消息手动确认。投递序号（`DeliveredFrom(ctx)`，1=首次）和各组 `max_retry` 决定应用重试窗口；broker 重新投递同一副本不会增加序号。

## MessageLoop 基座（consumer.go）

泛型模板 `MessageLoop[P proto.Message]` 承载消息循环公共流程（`HandleMessage`）：

1. 从消息头取 `trace_id` / `send_at` / `message_id`，注入 context；
2. `proto.Unmarshal` 出消息（`oneof` 类型名用于日志），失败转死信；
3. 带 `consumer.handle_timeout`（默认 30s）的 context 调用 `dispatch(ctx, m, messageID)`；业务依赖须响应取消；
4. `ACK` 确认完成，`RETRY` 按 1/2/3/5s 退避返回原组，仍失败且达到上限则转死信。handler panic 走同样的退避/死信逻辑；
5. 重试或死信副本发布确认后才 ACK 原投递；结算失败时订阅关闭通道，未确认消息返回队列。

生命周期：`Start()` 准备工作目录并订阅队列，`Close()` 取消 context 并等待消费循环结束。
业务依赖（Repo/S3/Dedup 等）由各消费者自持，基座仅持 MQ、日志与运行参数。

`utils.go` 提供消息 ID 解析（`ParseMessageID` 失败 RETRY / `ParseSnowflakeID` 失败 ACK）
与下游调用错误分类 `classifyErr`（见下文 ACK 约定）；
幂等处理统一为 `Dedup.ExecuteIdempotent`（去重登记与副作用同事务，重复投递跳过）原地展开。

**重试耗尽时保留业务终态处理**，不能只把消息送到死信队列：

| 场景 | 耗尽后的终态 |
| --- | --- |
| `upload_media`：原图始终未落地 | `UPLOADING → FAILED` + ACK（`failAsset`） |
| 媒体处理链失败（S3/DB/解码） | `PROCESSING（或 AUDITING）→ FAILED` + ACK（`processFail` → `failAsset`），错误带原因进 ERROR 日志 |
| `audit_post`：媒体在途 | `AUDITING → DRAFT` + ACK + 一条 Warn（业务裁决，不算失败） |
| `audit_post`：媒体终态不可用 | 立即 `DRAFT` |
| `audit_post`：文本审核服务不可用 | `AUDITING → DRAFT` + ACK（reason=`audit_unavailable`，未审内容绝不发布） |
| 清除类（`delete_post`/`deref_media`/`delete_media`/`ban_media`）与 panic 场景 | 无自动业务补偿；仍失败则进入该组死信队列 |

重试拓扑与上线前的策略配置见 [MQ 文档](../../packages/mq/mq.md)。

## MediaConsumer

`internal/consumer/media_consumer.go`，`cmd/consumer` 进程。处理 `media` 路由的 `MediaMessage`，驱动图片处理状态机；队列名取 `config.Consumer.Media.Name`。

| 消息 | 处理器 | 职责 |
| --- | --- | --- |
| `upload_media` | `HandleUploadMedia` | 校验原图、落 `MediaFile(ORIGIN)`，随后**在同一次投递内联**跑 `ProcessAsset`（图片审核 → 变体 → `ACTIVE`） |
| `audit_media` / `process_media` | `HandleAuditMedia` / `HandleProcessMedia` | 兼容入口（旧版四次消息接力的残留消息）：直接委托 `ProcessAsset`，状态守卫保证不重复转换 |
| `publish_media` | `HandlePublishMedia` | 兼容入口：仅记录日志后 `ACK`（已无待办副作用） |
| `delete_media` | `HandleDeleteMedia` | 删除 S3 对象 + 删除 `media_files` / `media_assets` 记录 |
| `ban_media` | `HandleBanMedia` | 封禁后删除各变体的 S3 对象（`assetFiles` 按 `(asset_id, type)` 等长配对取文件，历史实现长度不匹配导致该消息永远失败） |
| `deref_media` | `HandleDerefMedia` | 异步卸载：引用计数 -1（BFF 挂载点替换 / 删帖回收时发出，见 [bff](../bff/bff.md)）；非法资产 ID ACK 丢弃，其余失败延迟重试 |

> **为什么状态机不再拆消息**：`upload → audit → process → publish` 接力每跳都要等事务 outbox 的
> poller tick，3 跳实测把「PUT 完成 → ACTIVE」拖到 11s+（其中转换仅 ~0.7s），而审核与发布两步
> 都只有占位逻辑。收敛成一条消息 + 状态守卫直推后，链路时延 = 1 次 poller tick（`poller.interval`）
> + 转换耗时。

### HandleUploadMedia
1. 检查 S3 原图是否存在：消息在 `UploadMedia` 事务里就发出，常比客户端 PUT 早到几百毫秒，
   因此先在 handler 内**短轮询等落地**（`defaults.UploadObjectWait` = 2s，100ms 一查）——就地接住即可
   省掉一次退避重投（最小档 1s，是上传链路时延的大头）；仍未到则 `RETRY` 退避重投，
   窗口耗尽（`max_retry` 次投递）仍未到 → 判上传失败（`UPLOADING → FAILED`，守卫转移）。
2. 状态守卫：仅 `UPLOADING` 可推进，重复投递（At-least-once）不重复处理已推进资产。
3. 下载原图，`ValidateImage` 校验：大小、SHA256、实际格式、宽高（含 `MaxImageWidth/Height` 上限 8192）、元数据一致性、格式受支持。
4. 校验失败标记 `FAILED`；通过则落 `MediaFile(ORIGIN)`。
5. 内联调用 `ProcessAsset`（见下），不再发 `audit_media` 消息；已下载并校验过的原图字节直接透传，不重复下载。

### ProcessAsset
一次投递内跑完后续状态机（入口按状态白名单幂等：`ACTIVE`/终态直接 `ACK` 跳过）：
1. `UPLOADING → AUDITING`（图片审核入口段）；原图字节获取（复用调用方已下载的原图，否则下载一次）。
2. **图片审核（腾讯云 IMS）**：仅 `AUDITING` 段执行（`PROCESSING` 重投已过审不重复送审）。
   `Block/Review`（无复审后台从严）→ 清 S3 对象 + `AUDITING → BANNED`（先清后流转，崩溃重投重审幂等再清理）+ Warn 留痕；
   永久不可审（`ErrUnauditable`）→ `FAILED`（fail-closed 不重试）+ Warn；服务不可用 → `processFail`（RETRY → 耗尽 `FAILED`）。
3. `AUDITING → PROCESSING` → **只解码一次**，对 216 / 540 / 1080 三档：`EncodeThumb` 定宽缩放（Lanczos，仅缩小不放大）
   → webp 编码（质量 85）→ 上传 S3 → 算 SHA256 → 解码取尺寸 → 落 `MediaFile`。
4. `PROCESSING → ACTIVE`（守卫转移，重投时 `RowsAffected=0` 幂等成功）。
5. 任一步失败走 `processFail`：窗口内 `RETRY` 退避；投递次数耗尽则 `在途态 → FAILED` + ACK
   （错误信息带 cause，进 ERROR 日志），避免资产永久卡在 `PROCESSING`。

### HandleDeleteMedia
按四种类型查出所有 `MediaFile`，逐个删除 S3 对象，再在事务内删除 `media_files` 与 `media_assets` 记录。

## PostConsumer

`internal/consumer/post_consumer.go`，`cmd/consumer` 进程。处理 `post` 路由的 `PostMessage`，驱动帖子状态机；队列名取 `config.Consumer.Post.Name`。

| 消息 | 处理器 | 职责 |
| --- | --- | --- |
| `audit_post` | `handleAuditPost` | 先**文本审核**（腾讯云 TMS，`title+full_text` 一次送审）：`Block/Review` → 回退 `DRAFT` + `metadata.audit` 失败提示（reason=`content_rejected`/`review_required`）；审核服务不可用 → 窗口内 `RETRY` 重投、耗尽回退 `DRAFT`（reason=`audit_unavailable`，**绝不静默放行未审内容**）；帖子已物理删除 → 幂等 `ACK`。通过后发布前置校验帖内媒体全部 `ACTIVE`，判定用**终态白名单**（`FAILED`/`ERROR`/`BANNED`/`DELETED`/`UNSPECIFIED`、资产查无、槽位残缺）→ `ACK` 回退 `DRAFT`（reason=`media_unavailable`；**`BANNED`（图片审核拒绝）细分 reason=`media_banned`**）；**未列举的状态（含 media 侧未来新增在途态）保守按未就绪 `RETRY`**，避免枚举漂移把在途误判成终态。在途 `RETRY` 重投等就绪，**投递次数达 `max_retry` 仍不就绪则同样回退 `DRAFT`**（只转死信会让帖子留在 `AUDITING`）。回退属**预期业务裁决**：`ACK` + `nil` 错误 + 一条 Warn 留痕（`post_id`/`reason`/`message`/`cause`；幂等跳过时不回退、降级 Info），不记 Error 以免污染告警。全部通过后同事务 `AUDITING→PUBLISHED` + 发 `publish_post` |
| `publish_post` | `handlePublishPost` | 发布后下游处理（占位：仅记录日志，不阻塞 ACK） |
| `delete_post` | `handleDeletePost` | 同事务物理删除软删帖子（仅 `DELETED` 行）及其媒体关联、该帖全部评论行与全部点赞/收藏明细（任意状态一并清，计数随帖子行消失，明细必须清否则污染「我点赞/收藏的帖子」列表），并按被删关联逐槽位写 outbox `deref_media` 卸载消息（资产引用计数回收，删几槽减几槽，重复投递幂等） |
| `ban_post` | `handleBanPost` | 封禁后的下游处理 |

## DiscoverIndexConsumer

`internal/consumer/discover_index_consumer.go`，**跑在 `cmd/discover` 进程内**。处理 `post` 路由的 `PostMessage`，驱动 Meilisearch 索引同步；队列名取 `config.Consumer.Discover.Index.Name`。
`Start()` 先 `EnsurePostsIndex` 幂等确保 `posts` 索引存在并应用设置（fail-fast），再建立消费循环。
索引文档组装/设置收敛在 `packages/meili`（`NewPostIndexDoc` / `PostsIndexSettings`），
consumer 侧仅做 proto→`map` 字段提取（`postIndexFields`）薄编排。

| 消息 | 处理器 | 职责 |
| --- | --- | --- |
| `publish_post` | `handleUpsertPostIndex` | 拉 `post.GetPostsByIDs` → 提取字段建 `PostIndexDoc` → `UpsertPost` 写 `posts` 索引（仅 PUBLISHED；非 PUBLISHED/结果缺失降级跳过并 Warn） |
| `ban_post` / `delete_post` | `handleRemovePostIndex` | `RemovePost` 按主键删除索引文档（删不存在的键为 no-op） |
| `audit_post` | — | 审核中间态不进索引（仅 PUBLISHED 进索引），直接 ACK |

幂等双保险：`Dedup.ExecuteIdempotent`（msgID 去重登记与索引写入同事务，重复投递跳过）+ Meili 按主键
upsert/delete 天然幂等；索引任务阻塞至生效（`WaitForTask`），失败延迟重试。文档 schema 与索引设置见
[meili](../../packages/meili/meili.md)。

## FanoutConsumer

`internal/consumer/fanout_consumer.go`，**跑在 `cmd/discover` 进程内**。处理 `post` 路由的 `PostMessage`，做关注流推拉分流（见 [discover](../discover/discover.md)）；队列名取 `config.Consumer.Discover.Fanout.Name`。
与 DiscoverIndexConsumer 各用独立队列，分别重试。

| 消息 | 处理器 | 职责 |
| --- | --- | --- |
| `publish_post` | `handlePublishFanout` | 取帖（PUBLISHED 校验）→ 查粉丝数 → 防抖动判定分流：大V先晋升回填（缓存 key 缺失时取承诺窗口内已发布帖 `BulkAppend` 原子补历史；瞬时错误 RETRY 重投，耗尽/终态降级跳过保当前帖供给线）再写发件箱缓存（`AuthorTimelineCache.Append`，达到晋升线时追加失败则重投，耗尽进死信，不降级扇出）；跌破晋升线但大V标识仍有效时，不续标识 TTL，当前帖同时写缓存和收件箱，不补发历史帖；跌破线且标识已过期则仅扇出。扇出走 `GetFollowers` 全量分页和 `FanoutRepo.WriteInbox`；分流后发帖钩子 `HotPool.Add` 0 分占位入热池（失败降级不阻塞） |
| `audit_post` / `ban_post` / `delete_post` | — | 扇出只关心发布事件（删帖不级联收件箱，由保留期回收），直接 ACK |

## ValidateImage

校验原图，返回错误即视为校验失败（业务失败，标 `FAILED`，不重试）：
- `SizeBytes` 与实际长度一致；
- `Sha256Sum` 与实际一致；
- `image.DecodeConfig` 探测的实际格式与声明 `Format` 一致；
- 宽高为正且 ≤ 8192，且与元数据一致；
- 格式受支持（PNG/JPG/WEBP）。

## ACK 约定

- `ACK = true`：处理完成（含业务失败已妥善落状态），从队列移除。
- `RETRY = false`：可重试错误（如 S3/DB 抖动），延迟重试。
- 消息体解析失败直接转死信。
- **下游调用错误分类（`utils.go` `classifyErr`）**：
  - 连接层 `Unavailable` / `Unknown` / `DeadlineExceeded` / `ResourceExhausted` 与非 connect 依赖错误（DB/Redis/Meili/S3 抖动）→ `RETRY`（瞬时，重投有意义）；
  - 连接层其余码（`InvalidArgument` / `Unimplemented` / `Internal` 等）→ `ACK`（永久，重投无用，不再重投）；
  - 业务 `fail`（`resp.Msg.GetFail()`）是服务端已裁决的**终态**，不重投（重投只会得到同样裁决）：
    按码处置（如 `NotFound` 降级跳过 + Warn、`InvalidID` / 未知码 `ACK` + Error 人工关注）；
    深层调用经 `errBizFail` 哨兵把终态语义穿透错误链，由上层 `classifyErr` 判 `ACK`。
