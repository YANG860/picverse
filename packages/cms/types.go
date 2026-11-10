// Package cms 腾讯云内容安全（CMS，Content Moderation System）客户端薄封装：
// 文本审核（TMS TextModeration）与图片审核（IMS ImageModeration）的统一出入口。
// 薄封装风格对齐 packages/meili：业务方依赖 TextModerator / ImageModerator 接口，SDK 细节收敛包内。
//
// 失败语义（调用方契约，勿破坏）：
//   - 业务拒绝不是 error：返回 *Result（Suggestion=Block/Review，Allowed()=false）；
//   - error 仅三类：ErrUnavailable（服务不可用：超时/限流/欠费/网络/服务端错误，可重试或兜底）、
//     ErrUnauditable（内容永久不可审：格式/尺寸/大小不合格，重试无意义，fail-closed 处置）、
//     其余为送审参数错误（调用方契约 bug，需修调用方）。
package cms

import (
	"context"
	"encoding/base64"
	"errors"
	"regexp"
	"unicode/utf8"
)

// TextModerator 文本内容审核接口（腾讯云 TMS TextModeration）。
// 业务方只依赖本接口，测试以 fake 实现注入。
type TextModerator interface {
	// ModerateText 送审一段文本。
	// 返回约定：业务拒绝不是 error——返回 Result（Suggestion=Block/Review，Allowed()=false）；
	// error 见包注释的失败语义。
	ModerateText(ctx context.Context, text string, opts AuditOpts) (*Result, error)
}

// ImageModerator 图片内容审核接口（腾讯云 IMS ImageModeration）。
// 业务方只依赖本接口，测试以 fake 实现注入。
type ImageModerator interface {
	// ModerateImage 送审一张图片（原始文件字节）。
	// 返回约定同 TextModerator：业务拒绝返回 Result，error 仅表示服务不可用或内容永久不可审。
	// 超出 IMS 单次入参大小限制的图片由实现内降采样后送审（内容不变，识别效果略降）。
	ModerateImage(ctx context.Context, image []byte, opts AuditOpts) (*Result, error)
}

// Suggestion 腾讯云内容安全处置建议（原文枚举，TMS/IMS 一致）
type Suggestion string

const (
	// SuggestionPass 未识别到风险
	SuggestionPass Suggestion = "Pass"
	// SuggestionReview 建议人工二次确认
	SuggestionReview Suggestion = "Review"
	// SuggestionBlock 建议直接做违规处置
	SuggestionBlock Suggestion = "Block"
)

// Result 内容审核结果（TMS/IMS 共用顶层字段；Keywords 仅文本审核返回）
type Result struct {
	// Suggestion 处置建议（Pass/Review/Block）
	Suggestion Suggestion
	// Label 优先级最高的恶意标签（Normal/Porn/Abuse/Ad/…）
	Label string
	// SubLabel Label 下的二级子标签（更细分的违规点）
	SubLabel string
	// Score SubLabel 置信度（0-100）
	Score int64
	// Keywords 命中的关键词（仅文本审核，可能为空）
	Keywords []string
	// RequestID 腾讯云请求 ID（工单排查用）
	RequestID string
}

// Allowed 是否放行：仅 Pass 放行。
// 口径：Review（人工复审）当前无复审后台，与 Block 一律拒绝（从严）
func (r *Result) Allowed() bool {
	return r != nil && r.Suggestion == SuggestionPass
}

// AuditOpts 送审可选参数
type AuditOpts struct {
	// DataID 调用方数据标识（如 post-123 / media-456），供腾讯云控制台按数据回溯。
	// 取值限英文字母、数字、_ - @ #，≤64 字符（client 内会净化非法字符）
	DataID string
}

// ErrUnavailable 审核服务不可用哨兵（超时/限流/欠费/网络/服务端错误）。
// 与业务拒绝严格分离：拒绝是 Result（业务裁决），不可用才是 error——
// 两类失败的调用方策略不同（拒绝→处置，不可用→重试/兜底）
var ErrUnavailable = errors.New("cms: moderation service unavailable")

// ErrUnauditable 内容永久不可审哨兵（图片格式/尺寸/体积不合格等 InvalidParameter 类错误）：
// 重试无意义，调用方应 fail-closed 判失败（绝不放行不可审的内容）
var ErrUnauditable = errors.New("cms: content unauditable")

// maxDataIDLen DataID 长度上限（腾讯云契约：≤64 字符）
const maxDataIDLen = 64

// dataIDInvalid 非法 DataID 字符（腾讯云契约：仅英文字母、数字、_ - @ #）
var dataIDInvalid = regexp.MustCompile(`[^A-Za-z0-9_\-@#]`)

// SanitizeDataID 净化 DataID 为腾讯云契约合法值：非法字符替换为 -，截断到 64 字符
func SanitizeDataID(id string) string {
	id = dataIDInvalid.ReplaceAllString(id, "-")
	if utf8.RuneCountInString(id) > maxDataIDLen {
		id = string([]rune(id)[:maxDataIDLen])
	}
	return id
}

func stringPtr(s string) *string { return &s }

// int64Ptr int64 指针构造
func int64Ptr(v int64) *int64 { return &v }

// base64Len n 字节 Base64 编码后的长度（不实际编码）
func base64Len(n int) int { return base64.StdEncoding.EncodedLen(n) }

// base64Encode 字节切片 Base64 编码
func base64Encode(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

// strValue 指针字符串安全解引用
func strValue(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// int64Value 指针整型安全解引用
func int64Value(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}
