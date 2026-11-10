package cms

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"rednote/config"
	"rednote/packages/logger"

	sdkerrors "github.com/tencentcloud/tencentcloud-sdk-go/tencentcloud/common/errors"
	tms "github.com/tencentcloud/tencentcloud-sdk-go/tencentcloud/tms/v20201229"
)

// maxContentRunes TMS 文本长度上限（unicode 字符计）。业务侧上限（标题 100/正文 1000/评论 500）
// 均远低于此，正常流量不会触发；防御非法直调
const maxContentRunes = 10000

// defaultsModerateTimeout 单次审核调用默认超时（config cms.timeout <= 0 时使用）
const defaultsModerateTimeout = 3 * time.Second

// lookupEnv 环境变量读取（包级变量，便于测试替换）
var lookupEnv = os.Getenv

// resolveSecrets 解析访问密钥：config 优先，环境变量 CMS_SECRET_ID/CMS_SECRET_KEY 覆盖（密钥可不落 yaml）
func resolveSecrets(cfg *config.Config) (secretID, secretKey string) {
	secretID = cfg.CMS.SecretID
	if v := strings.TrimSpace(lookupEnv("CMS_SECRET_ID")); v != "" {
		secretID = v
	}
	secretKey = cfg.CMS.SecretKey
	if v := strings.TrimSpace(lookupEnv("CMS_SECRET_KEY")); v != "" {
		secretKey = v
	}
	return secretID, secretKey
}

// requireEnabled 启用校验：enabled=false 返回 false（注入 Noop）；
// enabled=true 但缺密钥/地域直接 panic——启动期 fail-fast，避免运行期全员兜底
func requireEnabled(cfg *config.Config) (secretID, secretKey string, ok bool) {
	if cfg == nil || !cfg.CMS.Enabled {
		return "", "", false
	}
	secretID, secretKey = resolveSecrets(cfg)
	if secretID == "" || secretKey == "" {
		panic("cms: enabled but secret_id/secret_key missing (config cms.secret_* or env CMS_SECRET_ID/CMS_SECRET_KEY)")
	}
	if cfg.CMS.Region == "" {
		panic("cms: enabled but region missing (config cms.region, e.g. ap-guangzhou)")
	}
	return secretID, secretKey, true
}

// moderateTimeout 单次审核调用超时（config cms.timeout <= 0 用默认 3s）
func moderateTimeout(cfg *config.Config) time.Duration {
	if cfg.CMS.Timeout <= 0 {
		return defaultsModerateTimeout
	}
	return cfg.CMS.Timeout
}

// 编译期接口断言
var (
	_ TextModerator  = (*TMSClient)(nil)
	_ TextModerator  = (*NoopTextModerator)(nil)
	_ ImageModerator = (*IMSClient)(nil)
	_ ImageModerator = (*NoopImageModerator)(nil)
)

// NewTextModerator 构造文本审核器：Enabled=false 注入 Noop（直接放行，本地开发不依赖腾讯云）
func NewTextModerator(cfg *config.Config, lf logger.LoggerFactory) TextModerator {
	secretID, secretKey, ok := requireEnabled(cfg)
	if !ok {
		return &NoopTextModerator{log: lf.GetLoggerOf("cms.tms.noop")}
	}

	client, err := tms.NewClientWithSecretId(secretID, secretKey, cfg.CMS.Region)
	if err != nil {
		panic(fmt.Errorf("cms: create tms client failed: %w", err))
	}
	return &TMSClient{
		client:  client,
		bizType: cfg.CMS.BizType,
		timeout: moderateTimeout(cfg),
		log:     lf.GetLoggerOf("cms.tms"),
	}
}

// TMSClient 腾讯云 TMS 文本审核客户端
type TMSClient struct {
	client  *tms.Client
	bizType string
	timeout time.Duration
	log     *slog.Logger
}

// ModerateText 送审文本：UTF-8 → Base64 → TextModeration（Type=TEXT，SourceLanguage=zh）。
// error 分类：参数类错误包 ErrUnauditable（调用方契约 bug）；其余一律包 ErrUnavailable
func (c *TMSClient) ModerateText(ctx context.Context, text string, opts AuditOpts) (*Result, error) {
	if utf8.RuneCountInString(text) > maxContentRunes {
		return nil, fmt.Errorf("cms: text exceeds %d unicode chars: %w", maxContentRunes, ErrUnauditable)
	}

	req := tms.NewTextModerationRequest()
	req.Content = stringPtr(base64.StdEncoding.EncodeToString([]byte(text)))
	req.Type = stringPtr("TEXT")
	req.SourceLanguage = stringPtr("zh")
	if c.bizType != "" {
		req.BizType = stringPtr(c.bizType)
	}
	if id := SanitizeDataID(opts.DataID); id != "" {
		req.DataId = stringPtr(id)
	}

	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := c.client.TextModerationWithContext(callCtx, req)
	if err != nil {
		return nil, classifyErr(err)
	}

	p := resp.Response
	result := &Result{
		Suggestion: Suggestion(strValue(p.Suggestion)),
		Label:      strValue(p.Label),
		SubLabel:   strValue(p.SubLabel),
		Score:      int64Value(p.Score),
		RequestID:  strValue(p.RequestId),
	}
	for _, kw := range p.Keywords {
		if kw != nil {
			result.Keywords = append(result.Keywords, *kw)
		}
	}
	return result, nil
}

// classifyErr 错误分类（TMS/IMS 共用）：参数类错误（InvalidParameter*/InvalidParameterValue*）
// 是内容/调用方问题，重试无意义 → ErrUnauditable；其余（超时/限流/欠费/网络/服务端错误）→ ErrUnavailable
func classifyErr(err error) error {
	var sdkErr *sdkerrors.TencentCloudSDKError
	if errors.As(err, &sdkErr) {
		if strings.HasPrefix(sdkErr.Code, "InvalidParameter") {
			return fmt.Errorf("%w: %v", ErrUnauditable, err)
		}
	}
	return fmt.Errorf("%w: %v", ErrUnavailable, err)
}

// NoopTextModerator 文本审核关闭时的占位实现：一律放行（Label=Normal）
type NoopTextModerator struct {
	log *slog.Logger
}

// ModerateText 直接放行（Suggestion=Pass）
func (n *NoopTextModerator) ModerateText(_ context.Context, text string, opts AuditOpts) (*Result, error) {
	n.log.Debug("cms disabled, text moderation skipped", "data_id", opts.DataID, "runes", utf8.RuneCountInString(text))
	return &Result{Suggestion: SuggestionPass, Label: "Normal"}, nil
}
