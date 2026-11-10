package defaults

import "time"

// 收件箱（fanout_timelines）保留期清理默认参数（config.FanoutConfig 为 0 时回退）
const (
	// FanoutRetention 收件箱默认保留期（按帖子时间 post_created_at 口径，30 天）
	FanoutRetention = 30 * 24 * time.Hour
	// FanoutCleanupInterval 清理任务默认运行周期（1 小时）
	FanoutCleanupInterval = time.Hour
	// FanoutCleanupBatch 单条 DELETE 的批大小（ctid 批删，批间独立提交防长锁）
	FanoutCleanupBatch = 10000
	// FanoutBackfillLimit 晋升回填条数上限（大V缓存 key 缺失时回填承诺窗口历史的取数熸断，
	// 防高产作者拉爆取数；窗口内全量语义由时间截尾保证，正常作者远达不到）
	FanoutBackfillLimit = 500
)
