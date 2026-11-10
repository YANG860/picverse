package cms

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	sdkerrors "github.com/tencentcloud/tencentcloud-sdk-go/tencentcloud/common/errors"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestResultAllowed 放行口径：仅 Pass 放行；Block/Review（人工复审，无后台前从严）一律拒绝
func TestResultAllowed(t *testing.T) {
	assert.True(t, (&Result{Suggestion: SuggestionPass}).Allowed())
	assert.False(t, (&Result{Suggestion: SuggestionBlock}).Allowed())
	assert.False(t, (&Result{Suggestion: SuggestionReview}).Allowed())
	assert.False(t, (*Result)(nil).Allowed(), "nil 结果不得放行（fail-safe）")
}

// TestSanitizeDataID DataID 净化：非法字符替换为 -，超长截断到 64 字符
func TestSanitizeDataID(t *testing.T) {
	assert.Equal(t, "post-123", SanitizeDataID("post-123"))
	assert.Equal(t, "media-456", SanitizeDataID("media-456"))
	assert.Equal(t, "a-b-c", SanitizeDataID("a:b:c"), "非法字符（:）替换为 -")
	assert.Equal(t, "OK_abc-123@x#y", SanitizeDataID("OK_abc-123@x#y"), "合法字符集不动")

	long := SanitizeDataID("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	assert.Len(t, []rune(long), 64, "截断到 64 字符")
	assert.Empty(t, SanitizeDataID(""))
}

// TestNoopModerators 审核关闭：文本/图片一律放行
func TestNoopModerators(t *testing.T) {
	nt := &NoopTextModerator{log: slog.Default()}
	res, err := nt.ModerateText(context.Background(), "任意内容", AuditOpts{DataID: "post-1"})
	require.NoError(t, err)
	assert.True(t, res.Allowed())

	ni := &NoopImageModerator{log: slog.Default()}
	res, err = ni.ModerateImage(context.Background(), []byte{0xFF, 0xD8}, AuditOpts{DataID: "media-1"})
	require.NoError(t, err)
	assert.True(t, res.Allowed())
}

// TestClassifyErr 错误分类（TMS/IMS 共用）：参数类错误包 ErrUnauditable（不可重试）；
// 其余包 ErrUnavailable（可重试/兜底）
func TestClassifyErr(t *testing.T) {
	t.Run("超时/服务端错误 → ErrUnavailable", func(t *testing.T) {
		err := classifyErr(&sdkerrors.TencentCloudSDKError{Code: "InternalError.ErrTextTimeOut", Message: "timeout"})
		assert.ErrorIs(t, err, ErrUnavailable)
		assert.NotErrorIs(t, err, ErrUnauditable)

		err = classifyErr(&sdkerrors.TencentCloudSDKError{Code: "RequestLimitExceeded", Message: "limited"})
		assert.ErrorIs(t, err, ErrUnavailable)

		err = classifyErr(errors.New("connection reset"))
		assert.ErrorIs(t, err, ErrUnavailable, "非 SDK 错误（网络层）同样按不可用处理")
	})

	t.Run("参数类错误 → ErrUnauditable（内容/调用方问题，不可重试）", func(t *testing.T) {
		err := classifyErr(&sdkerrors.TencentCloudSDKError{Code: "InvalidParameter.ImageSizeTooSmall", Message: "too small"})
		assert.ErrorIs(t, err, ErrUnauditable)
		assert.NotErrorIs(t, err, ErrUnavailable)

		err = classifyErr(&sdkerrors.TencentCloudSDKError{Code: "InvalidParameterValue.InvalidFileContentSize", Message: "too big"})
		assert.ErrorIs(t, err, ErrUnauditable)
	})
}
