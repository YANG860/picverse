package consumer

import (
	"context"
	"fmt"
	"rednote/config"
	commonpb "rednote/gen/go/common/v1"
	postv1 "rednote/gen/go/post/v1"
	"rednote/gen/go/post/v1/postv1connect"
	userv1 "rednote/gen/go/user/v1"
	userv1connect "rednote/gen/go/user/v1/userv1connect"
	commonv1 "rednote/internal/common/v1"
	discoverv1 "rednote/internal/discover/v1"
	"rednote/packages/cache"
	"rednote/packages/defaults"
	"rednote/packages/errmsg"
	"rednote/packages/logger"
	"rednote/packages/mq"
	"strconv"
	"time"

	"connectrpc.com/connect"
	"gorm.io/gorm"
)

// FanoutConsumer 关注流扇出消费者：消费 post 流发布消息，推拉分流——
// 大V写发件箱缓存（pull 供给）、普通作者扇出粉丝收件箱。
// 与 DiscoverIndexConsumer 拆为独立 durable（失败隔离：各自重试预算/死信/进度，见 doc/internal/discover/discover.md）。
type FanoutConsumer struct {
	*MessageLoop[*postv1.PostMessage]
	PostService postv1connect.PostServiceClient
	UserService userv1connect.UserServiceClient
	Fanout      discoverv1.FanoutRepo
	Timeline    cache.AuthorTimelineCache
	HotPool     *cache.HotPoolCache
	Dedup       commonv1.ProcessedMessageRepository

	fanoutCap int64 // 大V晋升线（cfg.BigV.PromoteFollowers）：粉丝数 ≥ 该值写缓存走 pull，否则扇出

	// 晋升回填参数（缓存 key 缺失时补承诺窗口历史，见 doc/internal/discover/discover.md）
	retention     time.Duration // 承诺窗口（fanout.retention）：回填过滤窗口，与缓存截尾/收件箱保留期同口径
	backfillLimit int           // 单作者单次回填条数上限（取数熸断，防高产作者拉爆取数）
}

// NewFanoutConsumer 创建关注流扇出消费者（消费 post 流）
func NewFanoutConsumer(mqClient mq.MQClient, lf logger.LoggerFactory, cfg *config.Config,
	postService postv1connect.PostServiceClient, userService userv1connect.UserServiceClient,
	fanout discoverv1.FanoutRepo, timeline cache.AuthorTimelineCache, hotPool *cache.HotPoolCache,
	dedup commonv1.ProcessedMessageRepository) *FanoutConsumer {
	fanoutCap := cfg.BigV.PromoteFollowers
	if fanoutCap <= 0 {
		fanoutCap = defaults.BigVPromoteFollowers
	}
	retention := cfg.Fanout.Retention
	if retention <= 0 {
		retention = defaults.FanoutRetention
	}
	backfillLimit := cfg.Fanout.BackfillLimit
	if backfillLimit <= 0 {
		backfillLimit = defaults.FanoutBackfillLimit
	}
	c := &FanoutConsumer{
		PostService:   postService,
		UserService:   userService,
		Fanout:        fanout,
		Timeline:      timeline,
		HotPool:       hotPool,
		Dedup:         dedup,
		fanoutCap:     fanoutCap,
		retention:     retention,
		backfillLimit: backfillLimit,
	}
	c.MessageLoop = NewMessageLoop(
		newConsumer(cfg.Consumer.Discover.Fanout.Name, cfg.Consumer.Discover.Fanout.MaxRetry, "", cfg.Consumer.HandleTimeout,
			mqClient, lf, "fanout_consumer"),
		defaults.PostStream,
		func() *postv1.PostMessage { return &postv1.PostMessage{} },
		c.dispatch,
	)
	return c
}

// dispatch post 流消息分发（oneof → 扇出 handler）；错误分类语义见 utils.go。
// 扇出只关心发布事件（删帖不级联收件箱，由保留期回收，见 discover.md），其余直接确认
func (c *FanoutConsumer) dispatch(ctx context.Context, m *postv1.PostMessage, messageID string) (ack bool, err error) {
	switch message := m.Payload.(type) {
	case *postv1.PostMessage_PublishPost:
		return c.handlePublishFanout(ctx, message.PublishPost, messageID)
	case *postv1.PostMessage_AuditPost, *postv1.PostMessage_BanPost, *postv1.PostMessage_DeletePost:
		return ACK, nil
	default:
		return ACK, fmt.Errorf("unhandled post message")
	}
}

func (c *FanoutConsumer) handlePublishFanout(ctx context.Context, msg *postv1.PublishPost, messageID string) (ack bool, err error) {
	msgID, err := ParseMessageID(messageID)
	if err != nil {
		// message_id 缺失/非法：不登记不扇出，RETRY 等正确消息（宁可重试不可错登记）
		return RETRY, err
	}
	postID := msg.GetPostId()
	postUID, err := ParseSnowflakeID(postID, "post_id")
	if err != nil {
		return ACK, err
	}
	authorID := msg.GetAuthorId()
	authorUID, err := ParseSnowflakeID(authorID, "author_id")
	if err != nil {
		return ACK, err
	}

	// 取帖（发布时刻实体即 PUBLISHED；状态不一致降级跳过，与索引同步同口径）
	resp, err := c.PostService.GetPostsByIDs(ctx, connect.NewRequest(&postv1.GetPostsByIDsRequest{
		PostIds: []string{postID},
	}))
	if err != nil {
		return classifyErr(err), fmt.Errorf("post.GetPostsByIDs failed: %w", err)
	}
	var post *postv1.Post
	for _, r := range resp.Msg.GetResults() {
		if r.GetPostId() != postID {
			continue
		}
		if r.GetFail() || r.GetPost() == nil {
			c.log.Warn("post result unavailable，降级跳过扇出", "id", messageID, "post_id", postID)
			return ACK, nil
		}
		post = r.GetPost()
	}
	if post == nil || post.GetStatus() != postv1.PostStatus_POST_STATUS_PUBLISHED {
		c.log.Warn("post not published，降级跳过扇出", "id", messageID, "post_id", postID)
		return ACK, nil
	}
	// created_at 非法降级 0（与索引同口径：不阻塞链路）
	createdAt, _ := strconv.ParseInt(post.GetCreatedAt(), 10, 64)

	// 粉丝数（分流判定输入）；取帖/取数间粉丝激增由扇出拉取的安全阀兑底
	profResp, err := c.UserService.GetUserProfile(ctx, connect.NewRequest(&userv1.GetUserProfileRequest{Uid: authorID}))
	if err != nil {
		return classifyErr(err), fmt.Errorf("user.GetUserProfile failed: %w", err)
	}
	if profResp.Msg.GetFail() {
		// 业务 fail 是终态（重投只会得到同样裁决）：NotFound（作者不存在）降级跳过扇出；
		// InvalidID（消息数据坏）/ 未知业务码 ACK 丢弃并留 Error 人工关注
		code := profResp.Msg.GetErr().GetCode()
		if code == errmsg.NotFound.Code {
			c.log.Warn("author not found，降级跳过扇出", "id", messageID, "author_id", authorID)
			return ACK, nil
		}
		return ACK, fmt.Errorf("user.GetUserProfile fail: code=%d msg=%s", code, profResp.Msg.GetErr().GetMsg())
	}
	followers := profResp.Msg.GetProfile().GetStat().GetFollowers()

	applied, err := c.Dedup.ExecuteIdempotent(ctx, msgID, "fanout_publish", func(_ *gorm.DB) error {
		if err := c.dispatchPublishFanout(ctx, postUID.Int64(), authorUID.Int64(), createdAt, followers); err != nil {
			return err
		}
		// 发帖钩子：0 分占位入热池（新帖秒级可被探索位采样；补给非红线，失败降级不阻塞发布主链路）
		if err := c.HotPool.Add(ctx, postUID.Int64(), authorUID.Int64()); err != nil {
			c.log.Warn("hot pool add failed，降级跳过", "id", messageID, "post_id", postID, "error", err)
		}
		return nil
	})
	if err != nil {
		// 依赖瞬时故障 → RETRY；下游业务终态（errBizFail）→ ACK，不无谓重投
		return classifyErr(err), err
	}
	if !applied {
		c.log.Info("fanout skipped duplicate", "id", messageID, "post_id", postID)
	}
	return ACK, nil
}

// dispatchPublishFanout 发布分流主体（含防抖动，见 discover.md）：
// ① 粉丝 ≥ 晋升线：设/刷大V标识（mark_ttl 保持窗）→ 写发件箱缓存；
// ② 粉丝 < 线但标识在（抖动保持期）：仍写缓存保供给连续（不刷新 TTL，自然过期回归扇出）；
// ③ 粉丝 < 线且无标识：扇出收件箱。
// 抖动/首帖双写由归并 post_id 去重兜底（宁重不漏）
func (c *FanoutConsumer) dispatchPublishFanout(ctx context.Context, postID, authorID, createdAt, followers int64) error {
	viaCache, err := c.shouldAppendToCache(ctx, authorID, followers)
	if err != nil {
		return err
	}
	if viaCache {
		// 大V供给：缓存 key 缺失（首升/重升/缓存丢失）→ 先回填承诺窗口历史，再追加当前帖
		if err := c.backfillTimeline(ctx, authorID); err != nil {
			return err
		}
		return c.appendOrFallback(ctx, postID, authorID, createdAt) // ①② 大V供给
	}
	return c.fanoutToInbox(ctx, postID, authorID, createdAt) // ③ 普通作者
}

// backfillPageSize 晋升回填取数页大小（契约 common.v1.Cursor.limit < 1000，取 500 减往返）
const backfillPageSize = 500

// backfillTimeline 晋升回填：缓存 key 缺失（首升/标识过期后重升/缓存丢失自愈）时，
// 把作者承诺窗口（fanout.retention）内已发布帖子回填发件箱缓存，使"缓存 = 窗口内全量"
// 对晋升前帖子同样成立（新粉丝 pull 即见历史；老粉丝由收件箱路供给，双路重复由归并去重兕底）。
// 判据与读侧分流同源（key 存在性）；BulkAppend 单命令原子写入，杜绝部分写入造洞（重投可安全重触发）。
// 失败语义（回填是补给非红线，当前帖供给线是红线）：
//   - 瞬时错误且非末次投递 → RETRY 重投（回填先于追加，重投时 key 未建仍可重触发）；
//   - 永久错误/业务终态/重试耗尽 → 降级跳过回填，主链路继续追加（宁重不漏优先于历史完整）
func (c *FanoutConsumer) backfillTimeline(ctx context.Context, authorID int64) error {
	exists, err := c.Timeline.Exists(ctx, authorID)
	if err != nil {
		return c.degradeOrRetry(ctx, "exists check", authorID, err)
	}
	if exists {
		return nil // 已有缓存供给（正常大V发帖路径），回填无必要
	}
	entries, err := c.fetchWindowPosts(ctx, authorID)
	if err != nil {
		return c.degradeOrRetry(ctx, "fetch posts", authorID, err)
	}
	if len(entries) == 0 {
		return nil // 窗口内无可回填（新晋/久未发帖）：追加当前帖即建立缓存
	}
	if err := c.Timeline.BulkAppend(ctx, authorID, entries); err != nil {
		return c.degradeOrRetry(ctx, "bulk append", authorID, err)
	}
	return nil
}

// degradeOrRetry 回填失败裁决：瞬时错误且非末次投递 → 返回错误 RETRY 重投；
// 其余（永久错误/业务终态/重试耗尽）→ Warn 降级返回 nil，保当前帖供给线
func (c *FanoutConsumer) degradeOrRetry(ctx context.Context, op string, authorID int64, err error) error {
	if classifyErr(err) == RETRY && (c.maxRetry <= 0 || DeliveredFrom(ctx) < uint64(c.maxRetry)) {
		return fmt.Errorf("fanout: backfill %s (author %d) failed: %w", op, authorID, err)
	}
	c.log.Warn("backfill 降级跳过回填", "op", op, "author_id", authorID,
		"delivered", DeliveredFrom(ctx), "error", err)
	return nil
}

// fetchWindowPosts 取作者承诺窗口内已发布帖子（新→旧翻页）。
// viewer=author 取作者视角列表（含草稿/审核中）→ 本层过滤 PUBLISHED；
// 短页（游标空）/触达窗口下界/触达回填上限即停；created_at 非法条目跳过留痕（坏数据不入缓存）
func (c *FanoutConsumer) fetchWindowPosts(ctx context.Context, authorID int64) ([]cache.TimelineEntry, error) {
	uid := strconv.FormatInt(authorID, 10)
	cutoff := time.Now().Add(-c.retention).UnixMilli()
	entries := make([]cache.TimelineEntry, 0, 32)
	cursor := &commonpb.Cursor{Limit: backfillPageSize} // 首页无时间戳 → 全量（ParseTimeCursor 回退 now）
	for {
		resp, err := c.PostService.ViewPostByAuthor(ctx, connect.NewRequest(&postv1.ViewPostByAuthorRequest{
			ViewerId: uid, AuthorId: uid, Cursor: cursor,
		}))
		if err != nil {
			return nil, fmt.Errorf("post.ViewPostByAuthor failed: %w", err)
		}
		if resp.Msg.GetFail() {
			// 业务 fail 是终态：携带 errBizFail 哨兵，上层裁决为降级跳过
			return nil, fmt.Errorf("post.ViewPostByAuthor fail: code=%d msg=%s: %w",
				resp.Msg.GetErr().GetCode(), resp.Msg.GetErr().GetMsg(), errBizFail)
		}
		posts := resp.Msg.GetPosts()
		hitCutoff := false
		for _, p := range posts {
			if p.GetStatus() != postv1.PostStatus_POST_STATUS_PUBLISHED {
				continue // 草稿/审核中不入关注流
			}
			created, perr := strconv.ParseInt(p.GetCreatedAt(), 10, 64)
			if perr != nil {
				c.log.Warn("skip malformed backfill created_at", "author_id", authorID,
					"post_id", p.GetPostId(), "created_at", p.GetCreatedAt())
				continue
			}
			if created < cutoff {
				hitCutoff = true // 降序翻页：触窗口下界，后续页只会更旧
				continue
			}
			pid, perr := ParseSnowflakeID(p.GetPostId(), "post_id")
			if perr != nil {
				c.log.Warn("skip malformed backfill post_id", "author_id", authorID,
					"post_id", p.GetPostId(), "error", perr)
				continue
			}
			entries = append(entries, cache.TimelineEntry{PostID: pid.Int64(), CreatedAt: created})
			if len(entries) >= c.backfillLimit {
				return entries, nil // 触达回填上限（取数熸断）
			}
		}
		if hitCutoff || len(posts) == 0 || resp.Msg.GetCursor() == nil {
			return entries, nil // 触窗/空页/翻页到底
		}
		cursor = resp.Msg.GetCursor()
	}
}

// shouldAppendToCache 防抖动判定（①②③）：返回是否经发件箱缓存供给。
// ① 粉丝 ≥ 晋升线：设/刷大V标识（覆盖刷新 TTL）→ 缓存；
// ② 粉丝 < 线但标识在（保持期）→ 缓存（不续 TTL，窗口自然过期后回归③）；
// ③ 粉丝 < 线且无标识 → 扇出。标识读写失败 → RETRY 重投（瞬时错误，不静默降级）
func (c *FanoutConsumer) shouldAppendToCache(ctx context.Context, authorID, followers int64) (bool, error) {
	if followers >= c.fanoutCap {
		if err := c.Timeline.MarkBigV(ctx, authorID); err != nil {
			return false, fmt.Errorf("fanout: mark bigv author %d: %w", authorID, err)
		}
		return true, nil
	}
	marked, err := c.Timeline.IsBigV(ctx, authorID)
	if err != nil {
		return false, fmt.Errorf("fanout: read bigv mark author %d: %w", authorID, err)
	}
	return marked, nil
}

// appendOrFallback 大V供给：写发件箱缓存；失败 fallback 全量扇出（宁重不漏）：
// 新口径下读侧"miss=收件箱路"，帖子必须有收件箱供给线，不允许因缓存故障丢失
func (c *FanoutConsumer) appendOrFallback(ctx context.Context, postID, authorID, createdAt int64) error {
	if err := c.Timeline.Append(ctx, authorID, postID, createdAt); err == nil {
		return nil
	} else {
		c.log.Warn("timeline cache append failed，fallback 扇出",
			"author_id", authorID, "post_id", postID, "error", err)
	}

	fans, err := c.fetchFollowers(ctx, authorID)
	if err != nil {
		return err
	}
	return c.Fanout.WriteInbox(ctx, postID, authorID, createdAt, fans)
}

// fanoutToInbox 普通作者扇出：拉全量粉丝写扩散（幂等 ON CONFLICT DO NOTHING，重投安全）。
// 判定与拉取间粉丝小幅波动不设安全阀（秒级窗口差异个位数，多扇几行可接受，以判定为准）
func (c *FanoutConsumer) fanoutToInbox(ctx context.Context, postID, authorID, createdAt int64) error {
	fans, err := c.fetchFollowers(ctx, authorID)
	if err != nil {
		return err
	}
	return c.Fanout.WriteInbox(ctx, postID, authorID, createdAt, fans)
}

// fetchFollowers 游标分页拉取全量粉丝 uid（GetFollowers，limit 取上限减往返）。
// 契约：列表为空即翻页到底（暂无粉丝同理）
func (c *FanoutConsumer) fetchFollowers(ctx context.Context, authorID int64) ([]int64, error) {
	var fans []int64
	uid := strconv.FormatInt(authorID, 10)
	// 页大小 < 1000：common.v1.Cursor.limit 契约 int64.lt = 1000，取 500（拉全量粉丝，页大小不敏感）
	cursor := &commonpb.Cursor{Limit: 500}
	for {
		resp, err := c.UserService.GetFollowers(ctx, connect.NewRequest(&userv1.GetFollowersRequest{
			Uid: uid, Cursor: cursor,
		}))
		if err != nil {
			return nil, fmt.Errorf("user.GetFollowers failed: %w", err)
		}
		if resp.Msg.GetFail() {
			// 业务 fail 是终态：携带 errBizFail 哨兵，上层 classifyErr 分类为 ACK 丢弃
			return nil, fmt.Errorf("user.GetFollowers fail: code=%d msg=%s: %w",
				resp.Msg.GetErr().GetCode(), resp.Msg.GetErr().GetMsg(), errBizFail)
		}
		briefs := resp.Msg.GetUserBriefs()
		for _, b := range briefs {
			uid, perr := strconv.ParseInt(b.GetUid(), 10, 64)
			if perr != nil {
				c.log.Warn("skip malformed follower uid", "author_id", authorID, "uid", b.GetUid(), "error", perr)
				continue
			}
			fans = append(fans, uid)
		}
		if len(briefs) == 0 {
			return fans, nil
		}
		cursor = resp.Msg.GetCursor()
		if cursor == nil {
			return fans, nil
		}
	}
}

// postIndexFields post 实体 → 索引字段集合（proto → map 提取的薄编排，
// 索引文档组装/类型降级收敛在 meili.NewPostIndexDoc）。
