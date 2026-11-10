package post

import "time"

// AuditInfoKey posts.metadata 中的服务端保留键：发布失败提示信息（前端作者视角展示）。
// 服务端保留命名空间——用户提交的 metadata 一律剥离该键（防伪造提示/防误删服务端记录），
// 生命周期：发布失败回退 DRAFT 时写入；作者编辑草稿或重新发布时清除（见 doc/internal/post/post.md）
const AuditInfoKey = "audit"

// 发布失败原因枚举（AuditInfo.Reason，前端按此映射文案，message 仅为服务端默认兜底）
const (
	// AuditReasonContentRejected 内容审核拒绝（TMS Suggestion=Block）
	AuditReasonContentRejected = "content_rejected"
	// AuditReasonReviewRequired 内容需人工复审（TMS Suggestion=Review，无复审后台前从严拒绝）
	AuditReasonReviewRequired = "review_required"
	// AuditReasonAuditUnavailable 内容审核服务不可用（重投窗口耗尽仍不可用）
	AuditReasonAuditUnavailable = "audit_unavailable"
	// AuditReasonMediaUnavailable 媒体处理未完成或不可用（终态失败/耗尽）
	AuditReasonMediaUnavailable = "media_unavailable"
	// AuditReasonMediaBanned 图片审核拒绝（IMS Block/Review，资产已 BANNED 下架）
	AuditReasonMediaBanned = "media_banned"
)

// defaultMessage 各失败原因的默认中文提示（前端可按 Reason 自行映射文案）
var defaultMessage = map[string]string{
	AuditReasonContentRejected:  "内容包含违规信息，请修改后重新发布",
	AuditReasonReviewRequired:   "内容需要人工确认，请修改后重新发布",
	AuditReasonAuditUnavailable: "内容审核暂时不可用，请稍后重新发布",
	AuditReasonMediaUnavailable: "图片处理未完成或不可用，请检查图片后重新发布",
	AuditReasonMediaBanned:      "图片包含违规内容，请更换图片后重新发布",
}

// AuditInfo 发布失败提示信息（posts.metadata.audit 的 JSON 结构，前端作者视角展示）
type AuditInfo struct {
	// Reason 失败原因（content_rejected/review_required/audit_unavailable/media_unavailable）
	Reason string `json:"reason"`
	// Message 服务端默认中文提示（前端可按 Reason 映射覆盖）
	Message string `json:"message"`
	// Label/SubLabel/Score/Keywords/RequestID 审核命中详情（content_rejected/review_required 时有值）
	Label    string   `json:"label,omitempty"`
	SubLabel string   `json:"sub_label,omitempty"`
	Score    int64    `json:"score,omitempty"`
	Keywords []string `json:"keywords,omitempty"`
	// At 失败时间戳（unix 秒）
	At int64 `json:"at"`
	// RequestID 腾讯云请求 ID（工单排查用）
	RequestID string `json:"request_id,omitempty"`
}

// NewAuditInfo 构造失败提示（默认文案 + 当前时间戳）
func NewAuditInfo(reason string) *AuditInfo {
	return &AuditInfo{
		Reason:  reason,
		Message: defaultMessage[reason],
		At:      time.Now().Unix(),
	}
}

// ToMap 序列化为 metadata 存储形态（JSONMap 元素值，jsonb 可直接落库）
func (a *AuditInfo) ToMap() map[string]any {
	m := map[string]any{
		"reason":  a.Reason,
		"message": a.Message,
		"at":      a.At,
	}
	if a.Label != "" {
		m["label"] = a.Label
	}
	if a.SubLabel != "" {
		m["sub_label"] = a.SubLabel
	}
	if a.Score != 0 {
		m["score"] = a.Score
	}
	if len(a.Keywords) > 0 {
		kws := make([]any, 0, len(a.Keywords))
		for _, kw := range a.Keywords {
			kws = append(kws, kw)
		}
		m["keywords"] = kws
	}
	if a.RequestID != "" {
		m["request_id"] = a.RequestID
	}
	return m
}
