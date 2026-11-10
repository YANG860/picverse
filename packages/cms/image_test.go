package cms

import (
	"bytes"
	"image"
	"image/color"
	"image/jpeg"
	"testing"

	"github.com/disintegration/imaging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// makeJPEG 生成指定尺寸的测试 JPEG
func makeJPEG(t *testing.T, width, height int) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, width, height))
	for y := 0; y < height; y++ {
		for x := 0; x < width; x++ {
			img.Set(x, y, color.NRGBA{R: uint8(x), G: uint8(y), B: 128, A: 255})
		}
	}
	var buf bytes.Buffer
	require.NoError(t, jpeg.Encode(&buf, img, nil))
	return buf.Bytes()
}

// TestDownscaleForAudit 超限图降采样：长边 ≤ auditPreviewLongEdge、等比、可解码
func TestDownscaleForAudit(t *testing.T) {
	origin := makeJPEG(t, 6000, 4000)

	preview, err := downscaleForAudit(origin)
	require.NoError(t, err)
	require.NotEmpty(t, preview)
	assert.Less(t, len(preview), len(origin), "降采样后体积应显著缩小")

	img, err := imaging.Decode(bytes.NewReader(preview))
	require.NoError(t, err)
	assert.LessOrEqual(t, img.Bounds().Dx(), auditPreviewLongEdge)
	assert.LessOrEqual(t, img.Bounds().Dy(), auditPreviewLongEdge)
	assert.InDelta(t, 1.5, float64(img.Bounds().Dx())/float64(img.Bounds().Dy()), 0.02, "等比缩放（6000:4000=3:2）")
}

// TestDownscaleForAuditUnauditable 解码失败是内容永久不可审（格式损坏）
func TestDownscaleForAuditUnauditable(t *testing.T) {
	_, err := downscaleForAudit([]byte("not an image at all"))
	assert.ErrorIs(t, err, ErrUnauditable)
}

// TestBase64LenLimit 触发降采样的阈值口径：Base64 编码长度 > 10MB
func TestBase64LenLimit(t *testing.T) {
	assert.LessOrEqual(t, base64Len(7<<20), maxFileContentBytes, "7MB 原图不触发降采样")
	assert.Greater(t, base64Len(8<<20), maxFileContentBytes, "8MB 原图超过 10MB Base64 限制")
}
