package cms

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"time"

	"rednote/config"
	"rednote/packages/logger"

	"github.com/disintegration/imaging"
	ims "github.com/tencentcloud/tencentcloud-sdk-go/tencentcloud/ims/v20201229"
)

// maxFileContentBytes IMS FileContent Base64 编码后大小上限（腾讯云硬限 10MB）
const maxFileContentBytes = 10 << 20

// auditPreviewLongEdge 超限图降采样后的长边上限（内容不变、识别效果略降；2048 远高于 IMS 256×256 建议线）
const auditPreviewLongEdge = 2048

// 动图截帧默认值与上限（IMS MaxFrames 上限 5 帧，暂不支持上调）：
// 默认每 5 帧抽 1 帧、最多 5 帧——覆盖 GIF/动态 WEBP 首帧之外的内容，成本可控
const (
	defaultGifInterval  = 5
	defaultGifMaxFrames = 5
	maxGifFrames        = 5
)

// NewImageModerator 构造图片审核器：Enabled=false 注入 Noop（直接放行，本地开发不依赖腾讯云）
func NewImageModerator(cfg *config.Config, lf logger.LoggerFactory) ImageModerator {
	secretID, secretKey, ok := requireEnabled(cfg)
	if !ok {
		return &NoopImageModerator{log: lf.GetLoggerOf("cms.ims.noop")}
	}

	client, err := ims.NewClientWithSecretId(secretID, secretKey, cfg.CMS.Region)
	if err != nil {
		panic(fmt.Errorf("cms: create ims client failed: %w", err))
	}

	interval := cfg.CMS.GifInterval
	if interval <= 0 {
		interval = defaultGifInterval
	}
	frames := cfg.CMS.GifMaxFrames
	if frames <= 0 {
		frames = defaultGifMaxFrames
	}
	if frames > maxGifFrames {
		frames = maxGifFrames
	}
	return &IMSClient{
		client:      client,
		bizType:     cfg.CMS.BizType,
		timeout:     moderateTimeout(cfg),
		gifInterval: interval,
		gifFrames:   frames,
		log:         lf.GetLoggerOf("cms.ims"),
	}
}

// IMSClient 腾讯云 IMS 图片审核客户端
type IMSClient struct {
	client      *ims.Client
	bizType     string
	timeout     time.Duration
	gifInterval int64
	gifFrames   int64
	log         *slog.Logger
}

// ModerateImage 送审图片（原图字节）：超 FileContent 限制（Base64 ≤10MB）的图先降采样再送审；
// 动图按 gif_interval/gif_frames 截帧（否则 IMS 只审首帧）。
// error 分类：内容永久不可审（格式/尺寸/体积不合格）→ ErrUnauditable；其余 → ErrUnavailable
func (c *IMSClient) ModerateImage(ctx context.Context, image []byte, opts AuditOpts) (*Result, error) {
	if len(image) == 0 {
		return nil, fmt.Errorf("cms: empty image: %w", ErrUnauditable)
	}

	payload := image
	if base64Len(len(payload)) > maxFileContentBytes {
		preview, err := downscaleForAudit(payload)
		if err != nil {
			return nil, fmt.Errorf("cms: downscale oversized image failed: %w", err)
		}
		if base64Len(len(preview)) > maxFileContentBytes {
			return nil, fmt.Errorf("cms: image exceeds %d bytes even after downscale: %w", maxFileContentBytes, ErrUnauditable)
		}
		c.log.Info("oversized image downscaled for moderation", "data_id", opts.DataID,
			"origin_bytes", len(payload), "preview_bytes", len(preview))
		payload = preview
	}

	req := ims.NewImageModerationRequest()
	req.FileContent = stringPtr(base64Encode(payload))
	req.Type = stringPtr("IMAGE")
	req.Interval = int64Ptr(c.gifInterval)
	req.MaxFrames = int64Ptr(c.gifFrames)
	if c.bizType != "" {
		req.BizType = stringPtr(c.bizType)
	}
	if id := SanitizeDataID(opts.DataID); id != "" {
		req.DataId = stringPtr(id)
	}

	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := c.client.ImageModerationWithContext(callCtx, req)
	if err != nil {
		return nil, classifyErr(err)
	}

	p := resp.Response
	return &Result{
		Suggestion: Suggestion(strValue(p.Suggestion)),
		Label:      strValue(p.Label),
		SubLabel:   strValue(p.SubLabel),
		Score:      int64Value(p.Score),
		RequestID:  strValue(p.RequestId),
	}, nil
}

// downscaleForAudit 超限图降采样：解码 → 长边 ≤ auditPreviewLongEdge 等比缩小 → JPEG 重编码。
// 解码失败是内容永久不可审（格式损坏），包 ErrUnauditable
func downscaleForAudit(image []byte) ([]byte, error) {
	img, err := imaging.Decode(bytes.NewReader(image))
	if err != nil {
		return nil, fmt.Errorf("%w: decode failed: %v", ErrUnauditable, err)
	}
	img = imaging.Fit(img, auditPreviewLongEdge, auditPreviewLongEdge, imaging.Lanczos)

	var buf bytes.Buffer
	if err := imaging.Encode(&buf, img, imaging.JPEG, imaging.JPEGQuality(85)); err != nil {
		return nil, fmt.Errorf("encode preview failed: %w", err)
	}
	return buf.Bytes(), nil
}

// NoopImageModerator 图片审核关闭时的占位实现：一律放行（Label=Normal）
type NoopImageModerator struct {
	log *slog.Logger
}

// ModerateImage 直接放行（Suggestion=Pass）
func (n *NoopImageModerator) ModerateImage(_ context.Context, image []byte, opts AuditOpts) (*Result, error) {
	n.log.Debug("cms disabled, image moderation skipped", "data_id", opts.DataID, "bytes", len(image))
	return &Result{Suggestion: SuggestionPass, Label: "Normal"}, nil
}
