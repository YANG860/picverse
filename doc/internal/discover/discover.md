# discover 服务（搜推）

> 模块：`internal/discover/v1`（RPC / biz）+ `internal/consumer`（`DiscoverIndexConsumer` 索引同步 /
> `FanoutConsumer` 关注流扇出，独立 durable）。
> 入口 `cmd/discover`（`:8085`）：RPC handler + 双消费者同进程装配。

## 职责切分

- discover 只输出 `post_ids` / 排序信息（`proto/discover/v1/requests.proto`，内部接口，BFF 调用）；
  可见性过滤与 `PostCard` 组装收敛在 BFF（复用 SearchPosts 的回查组装路径）。
- `SearchPosts`：Meilisearch 双排序（综合/最新），offset 游标。
- `GetHotPosts`：热榜（热池全序翻页）；`GetRecommendFeed`：推荐流（热池候选 + seen 降权补位 + 打散 + 探索位）。
  热池（`rn:v1:hot:posts`）的入池/维护/热度分见 `plan_recommend_hot.md`（施工计划，落地部分如下）。

## GetFollowingFeed（关注流）

写扩散/推拉结合：push（`fanout_timelines`，普通作者发帖扇出粉丝收件箱）+ pull（大V发件箱缓存现拉），
按 `(created_at, id)` 复合游标 2 路归并，`post_id` 去重，返回排序后的 `post_ids`。

- **面客契约**：`bff.v1.GetFollowingFeedRequest{cursor}` → BFF 拉全量关注列表（封顶）→ 调 discover。

### 推拉分流

写侧按粉丝数和大V标识分流；读侧始终读收件箱，再根据发件箱缓存 key 是否存在合并 pull 候选，不查大V标识。

### 防抖动（大V标识）

粉丝数在晋升线附近抖动会使供给路径频繁切换（缓存/收件箱交替）导致发帖缓存造洞，以
**大V标识 key**（`rn:v1:author:bigv:{uid}`，纯 TTL 哨兵）稳定路径：

1. 发帖查粉丝数（GetUserProfile）；
2. `followers >= 晋升线`：设标识 + 刷新 TTL（`bigv.mark_ttl`）→ 写发件箱缓存；
3. `followers < 晋升线` 但标识在：当前帖同时写发件箱缓存和粉丝收件箱，不刷新大V标识 TTL；
4. `followers < 线` 且无标识：当前帖仅扇出收件箱。

双写不补发旧帖。标识过期不删除发件箱，旧缓存仍可参与读侧归并，直至缓存自然过期。
标识读写失败 → RETRY 重投（瞬时错误，不静默降级）。

### 供给线覆盖（保留窗口 30 天）

承诺窗口 = `fanout.retention`（30d）；窗口外（30d 前）统一消失（收件箱清理 / 缓存截尾 + TTL，两边同语义）。

| 状态 | 帖子去向 | 供给线 |
|---|---|---|
| 普通作者 / 晋升前 | fanout | 收件箱（30d） |
| 粉丝达到晋升线 | 只写缓存（追加失败则重投，不扇出） | pull |
| 跌破晋升线但标识仍在 | 新帖双写，不补发旧帖 | 双路，按 `post_id` 去重 |
| 跌破晋升线且标识已过期 | 新帖仅扇出，旧缓存不主动清理 | 收件箱供给新帖；旧缓存存在时仍参与归并 |

- **对齐约束**：`cache.timeline_ttl`（30d）= `fanout.retention`（30d），改一个须对齐另一个。
  两者同源使"缓存 key 存在 ⇔ 该作者有承诺窗口内的帖子"等价（key 消亡时刻 = 作者最后帖子出窗时刻）。
- 残余风险：Redis 数据丢失（故障/淘汰）导致 key 提前消亡、大V期帖子断供——基础设施风险，
  由 Redis 持久化/主从缓解，不在应用层兜底。
- 晋升首帖 race（key 建立前粉丝读到 → 误分流收件箱）：不做防护，稍等刷新即可。

### 读路径（`GetFollowingFeed`，零回源 2 路归并）

```
GetFollowingFeed(uid, following_ids, cursor)
├─ 路A 收件箱：FanoutRepo.ReadInbox(uid, cursor, limit)        ← 普通作者、保持期双写供给
└─ 路B pull：foreach author ∈ following_ids:
       AuthorTimelineCache.Window(author, cursor, limit)
         miss=true   → 跳过（普通作者/超窗不活跃，收件箱路供给或不在承诺范围）
         miss=false  → 直接归并；短取 = 承诺窗口内见底，免回源
└─ 归并 top-limit + post_id 去重，短页即到底（游标置空）
```

零回源依据：缓存 = 承诺窗口内全量（按时间截尾），无条数截断 → 短取 ⇔ 承诺内真见底；
条数保险丝（`cache.timeline_capacity`，默认 5000）仅防事故刷帖。

**全局单游标** `(created_at, post_id)`（`utils.ParseMergeCursor`/`NewMergeCursor`，编码 "ts:id"）：
各路同游标严格早于过滤，翻页游标 = 本页末条元组；到底判定 = 产出 < limit 即到底（游标置空，
proto：游标为空即到底（末页可带数据））。删帖行不剔除（`post_ids` 原样返回，BFF 回查过滤兜底）。

容错口径：缓存读失败不当作 miss（会丢大V供给线）→ 整体失败重试。

### 热榜 / 推荐流读路径

- **热榜 `GetHotPosts`**：`HotPool.TopN`（热度降序，offset 游标），短取即到底（池内全序、
  不剔除已删——BFF 过滤兜底）；不做 seen/个性化（榜单 = 可重复看的排行）。
- **推荐流 `GetRecommendFeed`**：候选扫描（`limit × scan_batch_factor` 批次）→ 两层优先收集：
  未曝光正文（批内热度序取至正文配额）→ 已曝光补位（**降权不剔除**：不足时按最久未曝光优先（LRS）
  复推补满，恒有内容可看）→ 同作者打散（滑窗 `scatter_window` 内同作者 ≤ 1，层内各自打散）→
  探索位（`explore_ratio` 比例随机采样，过 seen、去本页重复；只取未曝光，缺位由已曝光补位补满）→
  曝光记账（`SeenCache.Mark`；**复推重记刷新曝光时刻** → 刚复推的 LRS 序沉底，自然轮换）。
  产出顺序 = 打散正文（未曝光 → 已曝光补位）+ 探索位页尾。
  **短取 ≠ 到底**（打散/配额跳候选）：批内消费位置推进游标——已曝光候选被消费（产出或跳过均可，
  复推是兜底非承诺）；**未曝光永不被游标跳过**（正文配额满后遇未曝光即停，留给下页，宁缓不漏）；
  批用尽且批短（扫到池尾）才是到底（游标置空）。
  容错：候选/seen 失败整体重试（seen 失败不当"未曝光"防重复、不丢记账）；探索位采样失败降级跳过。
- 发帖钩子：`FanoutConsumer` 发布分流后 `HotPool.Add`（0 分占位，新帖秒级可被探索位采样；
  失败 Warn 降级不阻塞发布主链路）。

### 发帖侧链路（`FanoutConsumer.handlePublishFanout`）

```
PublishPost 消息 → 取帖（PUBLISHED 校验）→ GetUserProfile 取粉丝数
  → 达到晋升线：设/刷标识 → 写发件箱（追加失败则重投，不扇出）
  → 跌破线但标识在：写发件箱 + 扇出当前帖
  → 跌破线且无标识：仅扇出当前帖
```

- 写发件箱前保留已有的缓存缺失回填逻辑（见下节）；扇出仍通过 `GetFollowers` 全量分页后写 `FanoutRepo.WriteInbox`。
- 达到晋升线时，追加缓存失败按消费组预算重投，耗尽后进死信队列；不拉粉丝列表，不写收件箱。若写入始终未成功，帖子可能暂不出现在关注流。
- 保持期追加缓存失败时，仍执行原定的收件箱写入；收件箱写入失败则 RETRY 重投。
- **不设扇出安全阀**：判定与拉粉丝是秒级窗口，粉丝差异个位数，以判定为准照常扇出。
- 幂等：各写入天然幂等（upsert/ON CONFLICT/ZADD）+ 去重登记（msgID）；
  抖动/降级边界的双写由归并 `post_id` 去重兜底。

### 读侧分流契约（`AuthorTimelineCache.Window`）

- **miss = true**（key 不存在）→ 非 pull 对象，分流到收件箱路（普通作者/超窗不活跃）；
- **miss = false** → pull 对象，缓存即承诺窗口内全量，直接参与归并；短取（len < limit）= 承诺内见底，免回源；
- 缓存读失败不当作 miss → 整体失败重试。

### 发件箱缓存（`packages/cache` `AuthorTimelineCache`）

- per 作者 ZSET：member = `post_id`、score = `created_at`，恰为游标二元组 `(created_at, id)`；
  按时间截尾（`fanout.retention` 窗口外 member 移除，窗口内全量）+ 条数保险丝 + TTL
  `cache.timeline_ttl`（±10% 抖动）。
- 语义 = 加速层：DB 仍是事实源；key 存在性兼作 pull 分流判据（见上）。
- 不做删帖失效（与收件箱同口径，下游过滤兜底）。

### 晋升回填（大V缓存补窗口历史）

缓存写入只发生在发帖时刻——作者晋升前的帖子不在缓存（在老粉丝收件箱行里），新粉丝 pull 不到。
为使“缓存 = 窗口内全量”对晋升前帖子同样成立，`FanoutConsumer` 在大V供给路追加当前帖前判定
缓存 key 存在性（与读侧分流同源判据，`AuthorTimelineCache.Exists`）：

- **key 缺失**（首升 / 标识过期后重升 / 缓存丢失自愈——下次发帖即触发）→ 取作者承诺窗口内
  已发布帖子（`ViewPostByAuthor` 翻页，过滤 PUBLISHED + `created_at ≥ now − fanout.retention`，
  上限 `fanout.backfill_limit`）→ `BulkAppend` 单命令原子回填（防部分写入造洞，重投可安全重触发）
  → 再追加当前帖；
- **key 已在**（正常大V发帖路径）→ 直接追加，零额外开销。

失败语义（回填是补给非红线，当前帖供给线是红线）：瞬时错误且非末次投递 → RETRY 重投
（回填先于追加，重投时 key 未建仍可重触发）；永久错误 / 业务终态 / 重试耗尽（`DeliveredFrom` ≥
`max_retry`）→ 降级跳过回填，主链路继续追加（宁重不漏优先于历史完整）。老粉丝不受影响
（收件箱路供给），双路重复由归并 `post_id` 去重兕底。

单位口径：发件箱缓存 score = `created_at` = unix 毫秒（与收件箱 `post_created_at` / 归并游标
一致），时间截尾 cutoff 同为毫秒。

### 收件箱（`fanout_timelines`，sql/mysql/009）

复合主键 `(uid, post_id)`（扇出幂等：ON CONFLICT DO NOTHING），游标列 `(post_created_at, post_id)`
与 pull 路共享二元组。**不做删帖级联删除**：已删帖行留在收件箱，下游（BFF 回查组装时过滤）兜底，
行随保留期清理回收。

保留期清理：`FanoutCleaner`（internal/poller，跑在 cmd/poller，`fanout.retention` 30d /
`fanout.cleanup_interval` 1h）→ `FanoutRepo.CleanupExpired`（ctid 批删防长锁，按帖子时间口径，与游标一致）。

## 装配与配置

- **双 durable 消费者拆分**（失败隔离：各自重试预算/死信/进度）：`cmd/discover` 同进程跑
  `DiscoverIndexConsumer`（Meili 索引同步）与 `FanoutConsumer`（推拉分流），各自订阅 post 流、
  独立确认，互不拖累。
- `cmd/gen` `Discover` 装配集注入 `NewFanoutRepo`；`FanoutConsumer` 持 `FanoutRepo`/`AuthorTimelineCache`，
  `DiscoverIndexConsumer` 持 `MeiliRepo`。
- 配置：`config.yaml` `bigv.promote_followers` / `bigv.mark_ttl`；
  `fanout.retention`（同为回填窗口）/ `fanout.backfill_limit`（回填取数熸断）；
  `consumer.discover.index/fanout`（各自 durable 名与 `max_retry`）。
