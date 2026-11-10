package consumer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	"io"
	"rednote/config"
	mediav1 "rednote/gen/go/media/v1"
	commonv1 "rednote/internal/common/v1"
	media "rednote/internal/media/models"
	v1 "rednote/internal/media/v1"
	"rednote/packages/cms"
	"rednote/packages/defaults"
	"rednote/packages/logger"
	"rednote/packages/mq"
	"rednote/packages/oss"
	"rednote/packages/utils"
	"strconv"
	"time"

	"github.com/chai2010/webp"
	"github.com/disintegration/imaging"
	"gorm.io/gorm"

	_ "golang.org/x/image/webp"
)

type MediaConsumer struct {
	*MessageLoop[*mediav1.MediaMessage]
	Repo    v1.MediaRepository
	S3      oss.S3Repo
	Dedup   commonv1.ProcessedMessageRepository
	Auditor cms.ImageModerator

	// waitObjectTimeout 上传确认消息在 handler 内短轮询等直传落地的时长（0 表示只查一次）。
	// upload_media 消息在 UploadMedia 事务里就发出，通常比客户端 PUT 完成早几百毫秒；
	// 短等待能就地接住对象，省掉一次 Nak 退避重投（首档退避 1s，是上传时延的大头）
	waitObjectTimeout time.Duration
}

var (
	AllMediaTypes = [4]mediav1.MediaFileType{
		mediav1.MediaFileType_MEDIA_FILE_TYPE_ORIGIN,
		mediav1.MediaFileType_MEDIA_FILE_TYPE_216,
		mediav1.MediaFileType_MEDIA_FILE_TYPE_540,
		mediav1.MediaFileType_MEDIA_FILE_TYPE_1080,
	}
	// VariantTypes 三档变体档位（ORIGIN 之外）
	VariantTypes = [3]mediav1.MediaFileType{
		mediav1.MediaFileType_MEDIA_FILE_TYPE_216,
		mediav1.MediaFileType_MEDIA_FILE_TYPE_540,
		mediav1.MediaFileType_MEDIA_FILE_TYPE_1080,
	}
)

func NewMediaConsumer(mqClient mq.MQClient, s3 oss.S3Repo, lf logger.LoggerFactory, cfg *config.Config, repo v1.MediaRepository, dedup commonv1.ProcessedMessageRepository, auditor cms.ImageModerator) *MediaConsumer {
	c := &MediaConsumer{
		Repo:              repo,
		S3:                s3,
		Dedup:             dedup,
		Auditor:           auditor,
		waitObjectTimeout: defaults.UploadObjectWait,
	}
	c.MessageLoop = NewMessageLoop(
		newConsumer(cfg.Consumer.Media.Name, cfg.Consumer.Media.MaxRetry, cfg.Consumer.Media.WorkingDir, cfg.Consumer.HandleTimeout,
			mqClient, lf, "media_consumer"),
		defaults.MediaStream,
		func() *mediav1.MediaMessage { return &mediav1.MediaMessage{} },
		c.dispatch,
	)
	return c
}

// dispatch media 消息分发（oneof → 业务 handler）；错误分类语义见 utils.go
func (c *MediaConsumer) dispatch(ctx context.Context, m *mediav1.MediaMessage, messageID string) (ack bool, err error) {
	switch message := m.Payload.(type) {
	case *mediav1.MediaMessage_DeleteMedia:
		return c.HandleDeleteMedia(ctx, message.DeleteMedia)
	case *mediav1.MediaMessage_UploadMedia:
		return c.HandleUploadMedia(ctx, message.UploadMedia)
	case *mediav1.MediaMessage_AuditMedia:
		return c.HandleAuditMedia(ctx, message.AuditMedia)
	case *mediav1.MediaMessage_ProcessMedia:
		return c.HandleProcessMedia(ctx, message.ProcessMedia)
	case *mediav1.MediaMessage_PublishMedia:
		return c.HandlePublishMedia(ctx, message.PublishMedia)
	case *mediav1.MediaMessage_BanMedia:
		return c.HandleBanMedia(ctx, message.BanMedia)
	case *mediav1.MediaMessage_DerefMedia:
		return c.HandleDerefMedia(ctx, message.DerefMedia, messageID)
	default:
		return ACK, fmt.Errorf("unhandled media message")
	}
}

func (c *MediaConsumer) HandleUploadMedia(ctx context.Context, message *mediav1.UploadMedia) (ack bool, err error) {

	assetID, err := ParseSnowflakeID(message.GetAssetId(), "asset_id")
	if err != nil {
		return ACK, err
	}

	exist, err := c.waitObject(ctx, message.Key)
	if err != nil {
		return RETRY, err
	}

	if !exist {
		// 短等待后仍未见对象（直传仍在进行/失败）：退避重投；窗口耗尽判上传失败（UPLOADING→FAILED 守卫转移）
		if DeliveredFrom(ctx) >= uint64(c.maxRetry) {
			return c.SetMediaAssetFailed(ctx, assetID.Int64(), errMediaUploadMissing)
		}
		return RETRY, nil
	}

	assetArr, err := c.Repo.GetMediaAssets(ctx, []int64{assetID.Int64()})
	if err != nil {
		return RETRY, err
	}

	if len(assetArr) == 0 {
		return ACK, fmt.Errorf("media asset does not exist")
	}

	// 状态守卫：仅 UPLOADING 可推进——At-least-once 重复投递不重复处理已推进资产
	if assetArr[0].Status != mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_UPLOADING {
		return ACK, nil
	}

	result, err := c.S3.Download(ctx, message.Key)
	if err != nil {
		return RETRY, err
	}
	defer func() { _ = result.Body.Close() }()

	data, err := io.ReadAll(result.Body)
	if err != nil {
		return RETRY, fmt.Errorf("failed to read object body: %w", err)
	}

	err = utils.ValidateImage(data, message.GetMeta())
	if err != nil {
		return c.SetMediaAssetFailed(ctx, assetID.Int64(), err)
	}

	file := &media.MediaFile{
		AssetID: assetID.Int64(),
		Bucket:  message.GetBucket(),
		ObjKey:  message.GetKey(),
		Type:    mediav1.MediaFileType_MEDIA_FILE_TYPE_ORIGIN,

		Height:    message.GetMeta().Height,
		Width:     message.GetMeta().Width,
		SizeBytes: message.GetMeta().SizeBytes,

		Sha256Sum: message.GetMeta().Sha_256Sum,
		Format:    message.GetMeta().Format,
	}
	// 重复写入（At-least-once 重投）由唯一键拦下，容忍
	if err = c.Repo.CreateMediaFile(ctx, file); err != nil && !errors.Is(err, gorm.ErrDuplicatedKey) {
		return RETRY, err
	}

	// 同一次投递内联推进后续状态（审核→处理→ACTIVE）：省掉消息接力的 poller tick 时延
	return c.ProcessAsset(ctx, assetID.Int64(), message.GetBucket(), message.GetKey(), message.GetUploaderId(), data)
}

// waitObject 等直传对象落地（消息通常比客户端 PUT 早到几百毫秒）：≤waitObjectTimeout 内 100ms 轮询。
// 在 handler 内短等而非立刻 Nak：退避重投最小档 1s，短等即可接住，省一次重投时延。
func (c *MediaConsumer) waitObject(ctx context.Context, key string) (bool, error) {
	deadline := time.Now().Add(c.waitObjectTimeout)
	for {
		exist, err := c.S3.Exist(ctx, key)
		if err != nil || exist || c.waitObjectTimeout <= 0 || time.Now().After(deadline) {
			return exist, err
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// processFail 处理链失败出口：窗口内退避重投；耗尽判失败（在途→FAILED + ACK）。
// 必须有耗尽兜底：JetStream 无死信，MaxDeliver 耗尽消息被静默丢弃，资产会永久卡在途态。
func (c *MediaConsumer) processFail(ctx context.Context, assetID int64, cause error) (bool, error) {
	if DeliveredFrom(ctx) < uint64(c.maxRetry) {
		return RETRY, cause
	}
	return c.SetMediaAssetFailed(ctx, assetID, cause)
}

// errMediaUploadMissing 窗口耗尽仍未见原图对象（直传失败/未发）：上传确认耗尽判失败的归因
var errMediaUploadMissing = errors.New("media origin object missing after retry window")

// SetMediaAssetFailed 把在途资产判为 FAILED（守卫转移，幂等）：上传校验失败/重投耗尽的统一落点；已 ACTIVE/终态保持原样。
// 查询或转移失败时 ACK + 带上下文错误：RETRY 已无预算（等价丢弃），交 ERROR 日志人工介入。
func (c *MediaConsumer) SetMediaAssetFailed(ctx context.Context, assetID int64, cause error) (bool, error) {
	assets, err := c.Repo.GetMediaAssets(ctx, []int64{assetID})
	if err != nil {
		return ACK, fmt.Errorf("mark media failed: asset status unreadable, asset_id=%d: %w (cause: %v)", assetID, err, cause)
	}
	if len(assets) == 0 {
		return ACK, fmt.Errorf("mark media failed: asset not found asset_id=%d (cause: %v)", assetID, cause)
	}

	from := assets[0].Status
	switch from {
	case mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_UPLOADING,
		mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_AUDITING,
		mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_PROCESSING:
		// 仅在途可判失败
	default:
		return ACK, nil
	}

	if _, err = c.Repo.SetMediaAssetStatus(ctx, assetID, from,
		mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_FAILED,
	); err != nil {
		return ACK, fmt.Errorf("mark media failed: guard transition %s→FAILED error, asset_id=%d: %w (cause: %v)",
			from, assetID, err, cause)
	}

	// ERROR 留痕供告警人工介入；归因看 cause（校验失败/重投耗尽/依赖故障）
	c.log.Error("media asset marked failed",
		"asset_id", strconv.FormatInt(assetID, 10),
		"from", from.String(),
		"cause", cause,
	)
	return ACK, fmt.Errorf("media asset failed after retry window exhausted asset_id=%d from=%s: %w", assetID, from, cause)
}

// ProcessAsset 资产处理主流程：一次投递内联跑完 图片审核 → 变体转换 → 置 ACTIVE（只写状态不发消息）。
// 状态链：UPLOADING → AUDITING → [审核] → PROCESSING → 三档变体 → ACTIVE；
// 审核拒绝 → 清对象 + BANNED；永久不可审 → FAILED；服务不可用 → RETRY、耗尽 FAILED——未审内容绝不 ACTIVE。
// 幂等：在途白名单推进，变体落库容忍重复键（重跑覆盖同内容对象）。
// origin 非空复用调用方已下载的原图字节（上传确认路径已读过一次，省第二次下载）。
func (c *MediaConsumer) ProcessAsset(ctx context.Context, assetID int64, bucket, key, uploaderID string, origin []byte) (ack bool, err error) {
	assets, err := c.Repo.GetMediaAssets(ctx, []int64{assetID})
	if err != nil {
		return c.processFail(ctx, assetID, err)
	}
	if len(assets) == 0 {
		return ACK, fmt.Errorf("media asset does not exist")
	}

	// 在途白名单推进（UPLOADING 先落 AUDITING）；ACTIVE 与终态 ACK 跳过：重投不重跑、不拉回中间态
	var from mediav1.MediaAssetStatus
	switch assets[0].Status {
	case mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_UPLOADING:
		if err = c.advanceStatus(ctx, assetID,
			mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_UPLOADING,
			mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_AUDITING,
		); err != nil {
			return c.processFail(ctx, assetID, err)
		}
		from = mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_AUDITING
	case mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_AUDITING:
		from = mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_AUDITING
	case mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_PROCESSING:
		from = mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_PROCESSING // 重投续跑：已过审，转换幂等
	default:
		return ACK, nil
	}

	originImageData := origin
	if len(originImageData) == 0 {
		result, err := c.S3.Download(ctx, key)
		if err != nil {
			return c.processFail(ctx, assetID, err)
		}
		defer func() { _ = result.Body.Close() }()

		originImageData, err = io.ReadAll(result.Body)
		if err != nil {
			return c.processFail(ctx, assetID, fmt.Errorf("failed to read object body: %w", err))
		}
	}

	// 图片审核只在 AUDITING 段执行（PROCESSING 重投已过审，不重复送审）
	if from == mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_AUDITING {
		passed, vAck, vErr := c.auditImage(ctx, assetID, originImageData)
		if !passed {
			return vAck, vErr // 已出终局裁决（BANNED/FAILED）或不可用重投
		}
	}

	if from != mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_PROCESSING {
		if err = c.advanceStatus(ctx, assetID, from, mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_PROCESSING); err != nil {
			return c.processFail(ctx, assetID, err)
		}
	}

	// 原图只解码一次，三档变体在同一张解码图上裁剪缩放
	originImage, err := imaging.Decode(bytes.NewReader(originImageData))
	if err != nil {
		return c.processFail(ctx, assetID, fmt.Errorf("failed to decode origin image: %w", err))
	}
	if err = c.convertVariants(ctx, assetID, bucket, originImage); err != nil {
		return c.processFail(ctx, assetID, err)
	}

	// PROCESSING→ACTIVE 守卫转移：重投（已是 ACTIVE）RowsAffected=0 幂等成功
	if _, err = c.Repo.SetMediaAssetStatus(ctx, assetID,
		mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_PROCESSING,
		mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_ACTIVE,
	); err != nil {
		return c.processFail(ctx, assetID, err)
	}

	// 终态留痕一条即可（含全部链路阶段，避免同一事件双条噪声）
	c.log.Info("media asset activated", "asset_id", strconv.FormatInt(assetID, 10), "uploader_id", uploaderID)
	return ACK, nil
}

// auditImage AUDITING 段图片审核（腾讯云 IMS）。
// 返回 pass=true 过审继续转换；pass=false 已出终局裁决/不可用处置，调用方直接返回 (ack, err)：
//   - 拒绝（Block/Review，无复审后台从严）→ 先清 S3 对象后流转 BANNED（崩溃重投重审、幂等再清理，
//     无“BANNED 但对象残留”窗口）；
//   - 永久不可审（格式/尺寸/体积不合格）→ FAILED 判死不重试（fail-closed，不放行不可审的图）；
//   - 服务不可用 → processFail（RETRY 重投，耗尽 FAILED）。
func (c *MediaConsumer) auditImage(ctx context.Context, assetID int64, image []byte) (pass, ack bool, err error) {
	res, auditErr := c.Auditor.ModerateImage(ctx, image, cms.AuditOpts{DataID: fmt.Sprintf("media-%d", assetID)})
	if auditErr != nil {
		if errors.Is(auditErr, cms.ErrUnauditable) {
			if _, terr := c.Repo.SetMediaAssetStatus(ctx, assetID,
				mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_AUDITING,
				mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_FAILED,
			); terr != nil {
				return false, ACK, fmt.Errorf("mark media failed after unauditable: guard transition AUDITING→FAILED error, 需人工确认 asset_id=%d: %w (cause: %v)", assetID, terr, auditErr)
			}
			c.log.Warn("media asset unauditable, marked failed",
				"asset_id", strconv.FormatInt(assetID, 10), "cause", auditErr)
			return false, ACK, nil
		}
		a, e := c.processFail(ctx, assetID, auditErr)
		return false, a, e
	}

	if res.Allowed() {
		return true, ACK, nil
	}

	// 拒绝：先清对象后流转状态（顺序保证崩溃窗口不残留违规对象）
	if err = c.cleanupAssetObjects(ctx, assetID); err != nil {
		a, e := c.processFail(ctx, assetID, fmt.Errorf("audit rejected cleanup failed: %w", err))
		return false, a, e
	}
	if err = c.advanceStatus(ctx, assetID,
		mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_AUDITING,
		mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_BANNED,
	); err != nil {
		a, e := c.processFail(ctx, assetID, err)
		return false, a, e
	}
	c.log.Warn("media asset rejected by moderation, banned",
		"asset_id", strconv.FormatInt(assetID, 10),
		"suggestion", string(res.Suggestion),
		"label", res.Label,
		"sub_label", res.SubLabel,
		"score", res.Score,
		"request_id", res.RequestID,
	)
	return false, ACK, nil
}

// convertVariants 原图一次解码后产出三档 webp 变体：缩放（仅缩小不放大）→ 编码 → 上传 → 落库。
// 落库容忍重复键（重投覆盖同内容对象）；失败上抛由 processFail 统一处置。
func (c *MediaConsumer) convertVariants(ctx context.Context, assetID int64, bucket string, originImage image.Image) error {
	for _, thumbType := range VariantTypes {
		webpData, err := EncodeThumb(originImage, thumbType)
		if err != nil {
			return err
		}

		thumbKey := utils.BuildKey(assetID, thumbType, mediav1.MediaFormat_MEDIA_FORMAT_WEBP)
		if _, err = c.S3.Upload(ctx, thumbKey, bytes.NewReader(webpData), int64(len(webpData)), "image/webp"); err != nil {
			return err
		}

		hash := sha256.Sum256(webpData)
		cfg, err := webp.DecodeConfig(bytes.NewReader(webpData))
		if err != nil {
			return err
		}

		file := &media.MediaFile{
			AssetID:   assetID,
			Bucket:    bucket,
			ObjKey:    thumbKey,
			Type:      thumbType,
			Height:    int64(cfg.Height),
			Width:     int64(cfg.Width),
			SizeBytes: int64(len(webpData)),
			Sha256Sum: hex.EncodeToString(hash[:]),
			Format:    mediav1.MediaFormat_MEDIA_FORMAT_WEBP,
		}
		if err = c.Repo.CreateMediaFile(ctx, file); err != nil && !errors.Is(err, gorm.ErrDuplicatedKey) {
			return err
		}
	}
	return nil
}

// advanceStatus 状态守卫转移（from→to）。0 行受影响表示已被其它投递推进，幂等继续。
func (c *MediaConsumer) advanceStatus(ctx context.Context, assetID int64, from, to mediav1.MediaAssetStatus) error {
	_, err := c.Repo.SetMediaAssetStatus(ctx, assetID, from, to)
	return err
}

// HandleAuditMedia / HandleProcessMedia 历史消息兼容入口：旧版本把链路拆成 audit→process→publish
// 三次消息接力，部署切换期间流里可能残留这两类消息，统一收敛到 ProcessAsset（状态守卫保证幂等）。
func (c *MediaConsumer) HandleAuditMedia(ctx context.Context, message *mediav1.AuditMedia) (ack bool, err error) {
	assetID, err := ParseSnowflakeID(message.GetAssetId(), "asset_id")
	if err != nil {
		return ACK, err
	}
	return c.ProcessAsset(ctx, assetID.Int64(), message.GetBucket(), message.GetKey(), message.GetUploaderId(), nil)
}

func (c *MediaConsumer) HandleProcessMedia(ctx context.Context, message *mediav1.ProcessMedia) (ack bool, err error) {
	assetID, err := ParseSnowflakeID(message.GetAssetId(), "asset_id")
	if err != nil {
		return ACK, err
	}
	return c.ProcessAsset(ctx, assetID.Int64(), message.GetBucket(), message.GetKey(), message.GetUploaderId(), nil)
}

// getTargetWidth 变体目标宽度（ORIGIN 不缩放）
func getTargetWidth(imgType mediav1.MediaFileType) int {
	switch imgType {
	case mediav1.MediaFileType_MEDIA_FILE_TYPE_216:
		return 216
	case mediav1.MediaFileType_MEDIA_FILE_TYPE_540:
		return 540
	case mediav1.MediaFileType_MEDIA_FILE_TYPE_1080:
		return 1080
	case mediav1.MediaFileType_MEDIA_FILE_TYPE_ORIGIN:
		return 0 // 原始尺寸，不缩放
	default:
		return 0
	}
}

// EncodeThumb 把已解码的原图缩放到指定档位并编码为 webp（仅缩小不放大）；调用方复用同一份解码结果。
func EncodeThumb(origin image.Image, imgType mediav1.MediaFileType) ([]byte, error) {
	targetWidth := getTargetWidth(imgType)

	img := origin
	if targetWidth > 0 && origin.Bounds().Dx() > targetWidth {
		img = imaging.Resize(origin, targetWidth, 0, imaging.Lanczos) // Lanczos 高质量缩放
	}

	var buf bytes.Buffer
	err := webp.Encode(&buf, img, &webp.Options{Quality: 85})
	if err != nil {
		return nil, fmt.Errorf("failed to encode webp: %w", err)
	}

	return buf.Bytes(), nil
}

// HandlePublishMedia 历史消息兼容入口：媒体置 ACTIVE 的消息接力已取消（见 ProcessAsset），
// 流中残留的 publish_media 消息直接 ACK——无待办副作用。
func (c *MediaConsumer) HandlePublishMedia(ctx context.Context, message *mediav1.PublishMedia) (ack bool, err error) {
	c.log.Info("legacy publish_media noop", "asset_id", message.GetAssetId())
	return ACK, nil
}

// assetFiles 取资产下全部类型的文件记录。
// GetMediaFiles 要求 ids/types 等长一一对应（zip 语义非笛卡尔积），故 asset_id 复制成等长切片
// （传 1 个 id + 4 个 type 会报 length mismatch——历史 ban_media 清理从未执行的 bug）。
func (c *MediaConsumer) assetFiles(ctx context.Context, assetID int64) ([]*media.MediaFile, error) {
	ids := make([]int64, len(AllMediaTypes))
	for i := range ids {
		ids[i] = assetID
	}
	return c.Repo.GetMediaFiles(ctx, ids, AllMediaTypes[:])
}

func (c *MediaConsumer) HandleDeleteMedia(ctx context.Context, message *mediav1.DeleteMedia) (ack bool, err error) {
	assetID, err := ParseSnowflakeID(message.GetAssetId(), "asset_id")
	if err != nil {
		return ACK, err
	}

	files, err := c.assetFiles(ctx, assetID.Int64())
	if err != nil {
		return RETRY, err
	}

	for _, file := range files {
		ok, err := c.S3.Exist(ctx, file.ObjKey)
		if err != nil {
			return RETRY, err
		}

		if !ok {
			continue
		}

		err = c.S3.DeleteObject(ctx, file.ObjKey)
		if err != nil {
			return RETRY, err
		}
	}

	err = c.Repo.Transaction(func(repo v1.MediaRepository) error {
		_, err := repo.DeleteMediaFiles(ctx, assetID.Int64())
		if err != nil {
			return err
		}
		_, err = repo.DeleteMediaAssets(ctx, []int64{assetID.Int64()})
		if err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return RETRY, err
	}

	c.log.Info("media deleted", "asset_id", message.GetAssetId())
	return ACK, nil
}

func (c *MediaConsumer) HandleBanMedia(ctx context.Context, message *mediav1.BanMedia) (ack bool, err error) {
	assetID, err := ParseSnowflakeID(message.GetAssetId(), "asset_id")
	if err != nil {
		return ACK, err
	}

	assets, err := c.Repo.GetMediaAssets(ctx, []int64{assetID.Int64()})
	if err != nil {
		return RETRY, err
	}
	if len(assets) == 0 {
		return ACK, nil
	}
	if assets[0].Status != mediav1.MediaAssetStatus_MEDIA_ASSET_STATUS_BANNED {
		return ACK, nil
	}

	if err := c.cleanupAssetObjects(ctx, assetID.Int64()); err != nil {
		return RETRY, err
	}
	c.log.Info("media ban cleanup done", "asset_id", message.GetAssetId())
	return ACK, nil
}

// cleanupAssetObjects 删除资产下全部 S3 对象（封禁/审核拒绝的内容下架）：
// 逐个 Exist+Delete，重复调用幂等（对象已删即跳过）；失败上抛由调用方决定重投。
func (c *MediaConsumer) cleanupAssetObjects(ctx context.Context, assetID int64) error {
	files, err := c.assetFiles(ctx, assetID)
	if err != nil {
		return err
	}

	for _, f := range files {
		exist, err := c.S3.Exist(ctx, f.ObjKey)
		if err != nil {
			return err
		}
		if !exist {
			continue
		}
		if err = c.S3.DeleteObject(ctx, f.ObjKey); err != nil {
			return err
		}
	}
	return nil
}

// HandleDerefMedia 异步卸载：引用计数 -1（BFF 挂载点替换/删帖回收时发出，替代同步 RPC）。
// 投递语义 AtLeastOnce：经 consumer_processed_messages 同事务去重登记（ApplyDerefIdempotent），
// 重复投递跳过、乱序无害（delta 可交换），恰好一次效果。
func (c *MediaConsumer) HandleDerefMedia(ctx context.Context, message *mediav1.DerefMedia, messageID string) (ack bool, err error) {
	msgID, err := ParseMessageID(messageID)
	if err != nil {
		// message_id 缺失/非法：不减数不登记，RETRY 等正确消息（宁可重试不可错减）
		return RETRY, err
	}
	assetID, err := ParseSnowflakeID(message.GetAssetId(), "asset_id")
	if err != nil {
		// 非法资产 ID 不可恢复，ACK 丢弃（与 HandleDeleteMedia 一致）
		return ACK, err
	}

	// 幂等执行（共用去重机制）：去重登记与计数变更同事务，恰好一次效果；重复投递跳过、乱序无害
	applied, err := c.Dedup.ExecuteIdempotent(ctx, msgID, "deref_media", func(tx *gorm.DB) error {
		return c.Repo.WithTX(tx).ModifyMediaAssetRefCount(ctx, []int64{assetID.Int64()}, []int64{-1})
	})
	if err != nil {
		return RETRY, err
	}
	if !applied {
		c.log.Info("deref skipped duplicate", "id", messageID, "asset_id", message.GetAssetId())
		return ACK, nil
	}
	c.log.Info("media ref decremented", "asset_id", message.GetAssetId())
	return ACK, nil
}
