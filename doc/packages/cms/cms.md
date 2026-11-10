# cms — 腾讯云内容安全客户端（文本 TMS + 图片 IMS）

代码：`packages/cms/`。腾讯云内容安全（CMS，[文本 TMS `TextModeration`](https://cloud.tencent.com/document/product/1124/51860) / [图片 IMS `ImageModeration`](https://cloud.tencent.com/document/product/1125/53273)）薄封装（风格对齐 [meili](../meili/meili.md)）：post 服务评论同步审核、consumer 帖子文本异步审核与媒体图片审核的统一出入口，业务方只依赖 `TextModerator` / `ImageModerator` 接口。文本/图片同属一个产品族（同账号密钥、同 `Suggestion/Label/Score` 裁决策语义），共用 `Result` 与错误分类。

## 失败语义（调用方契约）

| 返回 | 含义 | 调用方策略 |
| --- | --- | --- |
| `*Result`（`Allowed()`=true） | `Suggestion=Pass`，未识别到风险 | 放行 |
| `*Result`（`Allowed()`=false） | `Suggestion=Block/Review`，**业务拒绝不是 error** | 拒绝处置（评论 `ContentRejected`；帖子回退 `DRAFT`；图片 `BANNED` 下架） |
| `error`（`ErrUnavailable`） | 审核服务不可用（超时/限流/欠费/网络/服务端错误） | 评论 fail-open 放行+ERROR 留痕；帖子/图片 `RETRY` 重投、耗尽兜底 |
| `error`（`ErrUnauditable`） | 内容永久不可审（图片格式/尺寸/体积不合格等参数类错误） | fail-closed 判失败，不重试 |

**口径：`Review`（建议人工复审）当前无复审后台，与 `Block` 一律从严拒绝**（`Result.Allowed()` 仅 `Pass` 放行）。

## 接口

```go
type TextModerator interface {
    ModerateText(ctx context.Context, text string, opts AuditOpts) (*Result, error)
}

type ImageModerator interface {
    // 超出 IMS 单次入参大小限制的图片由实现内降采样后送审
    ModerateImage(ctx context.Context, image []byte, opts AuditOpts) (*Result, error)
}
```

- `AuditOpts.DataID`：调用方数据标识（`post-{id}` / `comment-{post_id}` / `media-{id}`），供腾讯云控制台回溯；
  `SanitizeDataID` 净化非法字符（限 `英文字母/数字/_-@#`，≤64 字符）
- `Result`：`Suggestion`（原文枚举 Pass/Review/Block）+ `Label`/`SubLabel`/`Score`/`Keywords`（仅文本）/`RequestID`

### 文本（TMS）

请求口径：`Type=TEXT`、`SourceLanguage=zh`、内容 UTF-8 → Base64（≤10000 unicode 字符）。

### 图片（IMS）

请求口径：`Type=IMAGE`、`FileContent` = 原图 Base64（**≤10MB 硬限**）：
- **超限降采样**：原图 Base64 超 10MB 时用 `imaging` 降采样（长边 ≤2048、等比、JPEG 重编码）后送审——内容不变、识别效果略降，不误伤合法大图
- **动图截帧**：GIF/动态 WEBP 默认只审首帧，按 `gif_interval`/`gif_max_frames` 截帧（默认每 5 帧抽 1 帧、最多 5 帧；IMS `MaxFrames` 上限 5）

## 实现

| 类型 | 说明 |
| --- | --- |
| `TMSClient` / `IMSClient` | 真实客户端（tencentcloud-sdk-go `tms/v20201229` / `ims/v20201229`）；单次调用超时 `config.cms.timeout`（默认 3s） |
| `NoopTextModerator` / `NoopImageModerator` | `config.cms.enabled=false` 时注入（一律放行），本地开发不依赖腾讯云 |

- 密钥来源：`config.cms.secret_id/secret_key`，环境变量 `CMS_SECRET_ID`/`CMS_SECRET_KEY` 优先（密钥可不落 yaml）
- 启用但缺密钥/地域 → 启动期 panic（fail-fast，避免运行期全员兜底）

## 配置（config.yaml）

```yaml
cms:
  enabled: false        # 总开关：false 注入 Noop 直接放行
  secret_id: ""         # 或环境变量 CMS_SECRET_ID
  secret_key: ""        # 或环境变量 CMS_SECRET_KEY
  region: "ap-guangzhou"
  biz_type: ""          # 控制台识别策略编号（文本/图片共用），留空用默认策略
  timeout: 3s
  gif_interval: 5       # 动图截帧：每 N 帧抽 1 帧
  gif_max_frames: 5     # 动图最大截帧数（IMS 上限 5，超出自动截断）
```

## 接入点

| 调用方 | 链路 | 失败处置 |
| --- | --- | --- |
| `internal/post/v1/biz.go` `auditComment` | 评论同步 | 拒绝 → `ContentRejected`（1308）；不可用 → fail-open + ERROR 留痕 |
| `internal/consumer/post_consumer.go` `handleAuditPost` | 帖子文本异步（`title+full_text` 一次送审） | 拒绝/不可用耗尽 → 回退 `DRAFT` + `metadata.audit` 失败提示（见 [post.md](../../internal/post/post.md)） |
| `internal/consumer/media_consumer.go` `ProcessAsset` | 图片异步（AUDITING 段） | 拒绝 → 清对象 + `BANNED`；永久不可审 → `FAILED`（不重试）；不可用 → `RETRY`→耗尽 `FAILED`（见 [media.md](../../internal/media/media.md)） |
