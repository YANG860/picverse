package consumer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"

	"rednote/config"
	mediav1 "rednote/gen/go/media/v1"
	"rednote/gen/go/media/v1/mediav1connect"
	postv1 "rednote/gen/go/post/v1"
	models "rednote/internal/post/models"
	v1 "rednote/internal/post/v1"
	"rednote/packages/cms"
	"rednote/packages/defaults"
	"rednote/packages/logger"
	"rednote/packages/mq"

	"connectrpc.com/connect"
	"gorm.io/datatypes"
)

type PostConsumer struct {
	*MessageLoop[*postv1.PostMessage]
	Repo         v1.PostRepository
	MediaService mediav1connect.MediaServiceClient
	Auditor      cms.TextModerator
}

func NewPostConsumer(mqClient mq.MQClient, lf logger.LoggerFactory, cfg *config.Config, mediaService mediav1connect.MediaServiceClient, repo v1.PostRepository, auditor cms.TextModerator) *PostConsumer {
	c := &PostConsumer{
		Repo:         repo,
		MediaService: mediaService,
		Auditor:      auditor,
	}
	c.MessageLoop = NewMessageLoop(
		newConsumer(cfg.Consumer.Post.Name, cfg.Consumer.Post.MaxRetry, cfg.Consumer.Post.WorkingDir, cfg.Consumer.HandleTimeout,
			mqClient, lf, "post_consumer"),
		defaults.PostStream,
		func() *postv1.PostMessage { return &postv1.PostMessage{} },
		c.dispatch,
	)
	return c
}

// dispatch post 消息分发（oneof → 业务 handler）；错误分类语义见 utils.go
func (c *PostConsumer) dispatch(ctx context.Context, m *postv1.PostMessage, _ string) (ack bool, err error) {
	switch message := m.Payload.(type) {
	case *postv1.PostMessage_AuditPost:
		return c.handleAuditPost(ctx, message.AuditPost)
	case *postv1.PostMessage_PublishPost:
		return c.handlePublishPost(ctx, message.PublishPost)
	case *postv1.PostMessage_BanPost:
		return c.handleBanPost(ctx, message.BanPost)
	case *postv1.PostMessage_DeletePost:
		return c.handleDeletePost(ctx, message.DeletePost)
	default:
		return ACK, fmt.Errorf("unhandled post message")
	}
}

// handleAuditPost 发布审核主流程：文本审核 → 媒体就绪校验 → 发布。
// 拒绝/不可用/媒体终态 → 回退 DRAFT + metadata.audit 失败提示；媒体在途 → RETRY 等就绪；全过 → 发布。
func (c *PostConsumer) handleAuditPost(ctx context.Context, msg *postv1.AuditPost) (ack bool, err error) {
	postID, err := ParseSnowflakeID(msg.PostId, "post_id")
	if err != nil {
		return ACK, err
	}

	posts, err := c.Repo.GetPosts(ctx, []int64{postID.Int64()})
	if err != nil {
		return classifyErr(err), err
	}
	if len(posts) == 0 {
		return ACK, nil // 帖子已物理删除：幂等跳过
	}

	// 文本审核（title+full_text 一次送审，省配额；命中定位靠 TMS HitSnippetInfos）
	res, err := c.Auditor.ModerateText(ctx, auditText(posts[0]), cms.AuditOpts{DataID: fmt.Sprintf("post-%s", msg.PostId)})
	if err != nil {
		return c.retryOrRevert(ctx, postID.Int64(), models.AuditReasonAuditUnavailable, err)
	}
	if !res.Allowed() {
		return c.SetPostStatusDraft(ctx, postID.Int64(), auditInfoFromResult(res), nil)
	}

	// 发布前置校验：帖内媒体全部 ACTIVE 才可对外可见
	if err := c.checkAllMediaActive(ctx, postID.Int64()); err != nil {
		return c.mediaCheckFail(ctx, postID.Int64(), err)
	}

	publishMsg := &postv1.PublishPost{
		PostId:   msg.PostId,
		AuthorId: msg.AuthorId,
	}

	return c.SetPostStatusActive(ctx, postID.Int64(), publishMsg)
}

// retryOrRevert 瞬时失败处置：窗口内 RETRY 重投等恢复；耗尽回退 DRAFT 供作者稍后重新发布。
// 必须有耗尽兜底：JetStream 无死信，MaxDeliver 耗尽后消息被静默丢弃，帖子会永久卡 AUDITING。
func (c *PostConsumer) retryOrRevert(ctx context.Context, postID int64, reason string, cause error) (bool, error) {
	if DeliveredFrom(ctx) >= uint64(c.maxRetry) {
		return c.SetPostStatusDraft(ctx, postID, models.NewAuditInfo(reason), cause)
	}
	return RETRY, cause
}

// mediaCheckFail 媒体就绪校验失败处置：在途 → retryOrRevert（RETRY→耗尽回 DRAFT）；
// 终态 → 回退 DRAFT 分因提示（BANNED=图片审核拒绝 media_banned，其余 media_unavailable）；
// 依赖故障/契约破坏 → RETRY。
func (c *PostConsumer) mediaCheckFail(ctx context.Context, postID int64, cause error) (bool, error) {
	switch {
	case errors.Is(cause, errMediaNotReady):
		return c.retryOrRevert(ctx, postID, models.AuditReasonMediaUnavailable, cause)
	case errors.Is(cause, errMediaUnusable):
		reason := models.AuditReasonMediaUnavailable
		var mErr *mediaUnusableError
		if errors.As(cause, &mErr) && mErr.status == mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_BANNED {
			reason = models.AuditReasonMediaBanned
		}
		return c.SetPostStatusDraft(ctx, postID, models.NewAuditInfo(reason), cause)
	default:
		return classifyErr(cause), cause
	}
}

// 媒体就绪性检查哨兵（checkAllMediaActive 判定，mediaCheckFail 据此分流处置）
var (
	errMediaNotReady = errors.New("media assets not ready") // 在途：瞬时，RETRY 等就绪
	errMediaUnusable = errors.New("media assets unusable")  // 终态/残缺：永不 ACTIVE，不发布
)

// mediaUnusableError 媒体终态不可用错误，携带状态供失败提示分因（BANNED=图片审核拒绝 media_banned）。
// Is 保持 errors.Is(err, errMediaUnusable) 旧语义（哨兵兼容层）。

type mediaUnusableError struct {
	status mediav1.MediaAssetStatus
}

func (e *mediaUnusableError) Error() string { return "media asset unusable" }
func (e *mediaUnusableError) Is(target error) bool {
	return target == errMediaUnusable
}

// checkAllMediaActive 发布前置校验：帖内媒体资产全部 ACTIVE 才允许发布；无媒体直接放行。
// 判定用“终态白名单”（FAILED/ERROR/BANNED/DELETED/UNSPECIFIED、资产查无、槽位残缺 → errMediaUnusable），
// 其余状态一律 errMediaNotReady 重试：刻意不枚举在途态——media 侧未来新增在途态落 default 即重试（正确），
// 枚举写法会把它误判成终态（沉默的功能回归）。依赖故障与契约破坏原样返回由调用方 RETRY。
func (c *PostConsumer) checkAllMediaActive(ctx context.Context, postID int64) error {
	medias, err := c.Repo.GetPostMedias(ctx, []int64{postID})
	if err != nil {
		return fmt.Errorf("post.GetPostMedias failed: %w", err)
	}

	// 槽位 → 资产去重（同一资产多槽位只核验一次）
	ids := make([]string, 0, len(medias))
	seen := make(map[int64]struct{}, len(medias))
	for _, m := range medias {
		if m == nil || m.Media == nil || m.Media.AssetID == 0 {
			// 槽位数据残缺无法核验，且不会自行恢复：按终态处置
			return fmt.Errorf("post %d media slot missing asset: %w", postID, errMediaUnusable)
		}
		if _, ok := seen[m.Media.AssetID]; ok {
			continue
		}
		seen[m.Media.AssetID] = struct{}{}
		ids = append(ids, strconv.FormatInt(m.Media.AssetID, 10))
	}
	if len(ids) == 0 {
		return nil
	}

	resp, err := c.MediaService.GetMediaAssets(ctx, connect.NewRequest(&mediav1.GetMediaAssetsRequest{Ids: ids}))
	if err != nil {
		return fmt.Errorf("media.GetMediaAssets failed: %w", err)
	}

	// 结果按 id 归位（服务端逐项回填请求 id）；缺项视为契约破坏，瞬时重投等正确结果
	got := make(map[string]*mediav1.MediaAssetResult, len(resp.Msg.GetResults()))
	for _, r := range resp.Msg.GetResults() {
		got[r.GetId()] = r
	}

	for _, id := range ids {
		r, ok := got[id]
		if !ok {
			return fmt.Errorf("media.GetMediaAssets missing result for asset %s", id)
		}
		if r.GetFail() || r.GetAsset() == nil {
			// 资产查无/ID 非法：终态，重投只会得到同样裁决
			return fmt.Errorf("media asset %s unavailable: %w", id, errMediaUnusable)
		}

		status := r.GetAsset().GetStatus()
		switch status {
		case mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_ACTIVE:
			// 就绪，继续核验下一资产
		case mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_FAILED,
			mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_ERROR,
			mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_BANNED,
			mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_DELETED,
			mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_UNSPECIFIED:
			// 携带状态的不可用错误：BANNED（图片违规）与其他终态的失败提示分因记录
			return fmt.Errorf("media asset %s status %s: %w", id, status, &mediaUnusableError{status: status})
		default:
			// 在途（UPLOADING/AUDITING/PROCESSING）与未来新增状态：保守按未就绪重试
			return fmt.Errorf("media asset %s status %s: %w", id, status, errMediaNotReady)
		}
	}
	return nil
}

func (c *PostConsumer) SetPostStatusActive(ctx context.Context, postID int64, message *postv1.PublishPost) (ack bool, err error) {
	publishMsg := &postv1.PostMessage{
		Payload: &postv1.PostMessage_PublishPost{
			PublishPost: message,
		},
	}

	// 单事务内完成状态流转与发件箱写入：AUDITING→PUBLISHED 未命中（0 行）则不发消息
	var rows int64
	err = c.Repo.Transaction(func(repo v1.PostRepository) error {
		mqMsg, err := mq.NewMQMessage(defaults.PostMessageStream, nil, publishMsg)
		if err != nil {
			return err
		}

		info, err := repo.SetPostStatus(ctx, postID,
			postv1.PostStatus_POST_STATUS_AUDITING,
			postv1.PostStatus_POST_STATUS_PUBLISHED,
		)
		if err != nil {
			return err
		}
		rows = info.RowsAffected
		if info.RowsAffected == 0 {
			return nil
		}

		return c.MQ.SendTX(ctx, mqMsg, repo.DB())
	})

	if err != nil {
		return RETRY, err
	}
	if rows > 0 {
		// 状态权威变更点留痕（区别于下游 hook 的 handlePublishPost 日志）
		c.log.Info("post published", "post_id", strconv.FormatInt(postID, 10))
	}

	return ACK, nil
}

// auditText 帖子送审文本：title + full_text 合并一次送审
func auditText(p *models.PostDetail) string {
	return p.Title + "\n" + p.FullText
}

// auditInfoFromResult 审核拒绝结果 → 失败提示（metadata.audit）：Review（人工复审，无后台前从严拒绝）
// 与 Block 分因记录，命中详情透传供前端提示与人工排查
func auditInfoFromResult(res *cms.Result) *models.AuditInfo {
	reason := models.AuditReasonContentRejected
	if res.Suggestion == cms.SuggestionReview {
		reason = models.AuditReasonReviewRequired
	}
	info := models.NewAuditInfo(reason)
	info.Label = res.Label
	info.SubLabel = res.SubLabel
	info.Score = res.Score
	info.Keywords = res.Keywords
	info.RequestID = res.RequestID
	return info
}

// SetPostStatusDraft 发布失败回退草稿并写失败提示（metadata.audit，供前端展示）：
// 事务内组合已有能力（GetMetaData 读旧值 → SetPostStatus 条件流转 AUDITING→DRAFT（0 行幂等跳过）
// → UpdateDraftMetaData 合并写入，仅 DRAFT 生效），状态与提示原子生效；AUDITING 态下草稿编辑被拒，无并发写窗口。
// 回退成功返回 ACK + nil：这是预期业务裁决不是处理失败（info/cause 记 Warn 留痕；随 ACK 返回 error 会污染告警）；
// 回退本身失败才 RETRY 重投。
func (c *PostConsumer) SetPostStatusDraft(ctx context.Context, postID int64, info *models.AuditInfo, cause error) (ack bool, err error) {
	var rows int64
	err = c.Repo.Transaction(func(repo v1.PostRepository) error {
		ok, meta, err := repo.GetMetaData(ctx, postID)
		if err != nil {
			return err
		}
		if !ok {
			return nil // 帖子已不存在（物理删除）：无需回退
		}

		re, err := repo.SetPostStatus(ctx, postID,
			postv1.PostStatus_POST_STATUS_AUDITING,
			postv1.PostStatus_POST_STATUS_DRAFT,
		)
		if err != nil {
			return err
		}
		rows = re.RowsAffected
		if re.RowsAffected == 0 {
			return nil // 已非 AUDITING（重复投递/已推进）：幂等跳过
		}

		merged := datatypes.JSONMap{}
		maps.Copy(merged, meta) // 保留用户键
		merged[models.AuditInfoKey] = info.ToMap()
		_, err = repo.UpdateDraftMetaData(ctx, postID, merged)
		return err
	})
	if err != nil {
		return RETRY, fmt.Errorf("revert post to draft failed: %w", err)
	}
	if rows == 0 {
		// 幂等跳过（已非 AUDITING）：未发生回退，Info 留痕而非 Warn（避免假告警）
		c.log.Info("post audit revert skipped (not auditing)",
			"post_id", strconv.FormatInt(postID, 10), "reason", info.Reason)
		return ACK, nil
	}

	// 预期业务裁决（非处理失败）：Warn 留痕，不记 Error 以免污染告警
	c.log.Warn("post publish failed, revert to draft",
		"post_id", strconv.FormatInt(postID, 10),
		"reason", info.Reason, "message", info.Message, "cause", cause)
	return ACK, nil
}

// handlePublishPost 帖子发布后的下游处理：暂无明确业务规范，占位留痕不阻塞 ACK（对齐 HandlePublishMedia）；
// 具体下游（动态流/通知等）待需求明确后补。发布状态变更的日志在 SetPostStatusActive。
func (c *PostConsumer) handlePublishPost(_ context.Context, msg *postv1.PublishPost) (ack bool, err error) {
	// TODO: 实现发布后的下游处理（动态流/通知等）
	c.log.Info("post publish downstream (placeholder)", "post_id", msg.PostId)
	return ACK, nil
}

// handleDeletePost 删帖消息的下游回收（同事务）：物理删除软删帖子行（仅 DELETED 行，见 repo.DeletePost）
// 及其下级明细——媒体关联、评论行、点赞/收藏明细（任意状态一并清；计数随帖子行消失无需回收）——
// 并按被删关联逐槽位写 outbox 卸载消息（deref_media → media consumer 递减引用计数）。
// 级联回收与删除同事务必达不漏；重复投递时 0 行命中即幂等成功（不重复发消息/减计数）。
func (c *PostConsumer) handleDeletePost(ctx context.Context, msg *postv1.DeletePost) (ack bool, err error) {
	postID, err := ParseSnowflakeID(msg.PostId, "post_id")
	if err != nil {
		return ACK, err
	}

	authorID, err := ParseSnowflakeID(msg.AuthorId, "author_id")
	if err != nil {
		return ACK, err
	}

	var assetIDs []int64
	var cmtRows, likeRows, favRows int64
	err = c.Repo.Transaction(func(repo v1.PostRepository) error {
		if _, err := repo.DeletePost(ctx, authorID.Int64(), postID.Int64()); err != nil {
			return err
		}

		ids, err := repo.DeletePostMedias(ctx, postID.Int64())
		if err != nil {
			return err
		}
		assetIDs = ids

		// 连带物理回收该帖评论行（软删/正常一并清；帖子行已删，comment_count 随之消失无需回收）；
		// 重复投递 0 行命中即幂等
		cmtInfo, err := repo.DeletePostComments(ctx, postID.Int64())
		if err != nil {
			return err
		}
		cmtRows = cmtInfo.RowsAffected

		// 级联回收点赞/收藏明细：计数随帖子行消失，但明细行必须清——
		// 否则孤儿行会被“我点赞/收藏的帖子”查询命中并指向不存在的帖子
		likeInfo, err := repo.DeletePostLikes(ctx, postID.Int64())
		if err != nil {
			return err
		}
		favInfo, err := repo.DeletePostFavourites(ctx, postID.Int64())
		if err != nil {
			return err
		}
		likeRows, favRows = likeInfo.RowsAffected, favInfo.RowsAffected

		// 逐槽位卸载消息与删除同事务写 outbox（SendTX），必达；每条消息唯一 ID，媒体侧幂等去重
		for _, assetID := range assetIDs {
			deref, err := mq.NewMQMessage(defaults.MediaMessageStream, nil, &mediav1.MediaMessage{
				Payload: &mediav1.MediaMessage_DerefMedia{
					DerefMedia: &mediav1.DerefMedia{AssetId: strconv.FormatInt(assetID, 10)},
				},
			})
			if err != nil {
				return err
			}
			if err := c.MQ.SendTX(ctx, deref, repo.DB()); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		return RETRY, err
	}

	// 事务提交后统一留痕（闭包内打日志会在回滚时谎报“已回收”）
	c.log.Info("post deleted, reclaimed",
		"post_id", msg.GetPostId(), "asset_ids", assetIDs,
		"comments", cmtRows, "likes", likeRows, "favourites", favRows)
	return ACK, nil
}

// handleBanPost 帖子封禁后的下游处理：暂无明确业务规范，占位留痕不阻塞 ACK（对齐 HandlePublishMedia）；
// 具体下游（媒体资产处置/通知等）待需求明确后补。
func (c *PostConsumer) handleBanPost(_ context.Context, msg *postv1.BanPost) (ack bool, err error) {
	// TODO: 实现封禁后的下游处理（媒体资产处置/通知等）
	c.log.Info("post ban downstream (placeholder)", "post_id", msg.PostId)
	return ACK, nil
}
