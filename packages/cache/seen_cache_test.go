package cache_test

import (
	"context"
	"testing"
	"time"

	"rednote/config"
	"rednote/packages/cache"
	"rednote/test/testredis"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newSeen 小窗口账本（过期滚动用例）
func newSeen(ttl time.Duration) *cache.SeenCache {
	return cache.NewSeenCache(testredis.New(), &config.Config{
		Recommend: config.RecommendConfig{SeenTTL: ttl},
	})
}

// TestSeenFilterMark 记账与过滤：等长对齐、未曝光全 false、记账后命中
func TestSeenFilterMark(t *testing.T) {
	s := newSeen(30 * 24 * time.Hour)
	ctx := context.Background()

	// 空账本：全未曝光
	seen, err := s.Filter(ctx, 1, []int64{1, 2, 3})
	require.NoError(t, err)
	assert.Equal(t, []bool{false, false, false}, seen)

	// 记账后命中（等长对齐）
	require.NoError(t, s.Mark(ctx, 1, []int64{2}))
	seen, err = s.Filter(ctx, 1, []int64{1, 2, 3})
	require.NoError(t, err)
	assert.Equal(t, []bool{false, true, false}, seen)

	// 用户隔离
	seen, err = s.Filter(ctx, 2, []int64{2})
	require.NoError(t, err)
	assert.Equal(t, []bool{false}, seen)

	// 空集 no-op
	seen, err = s.Filter(ctx, 1, nil)
	require.NoError(t, err)
	assert.Empty(t, seen)
	assert.NoError(t, s.Mark(ctx, 1, nil))
}

// TestSeenScores 曝光时刻读取：等长对齐、未曝光 Exists=false、曝光时刻 ≈ 记账时刻（LRS 排序输入）
func TestSeenScores(t *testing.T) {
	s := newSeen(30 * 24 * time.Hour)
	ctx := context.Background()

	before := time.Now().UnixMilli()
	require.NoError(t, s.Mark(ctx, 1, []int64{2}))
	after := time.Now().UnixMilli()

	scores, err := s.Scores(ctx, 1, []int64{1, 2, 3})
	require.NoError(t, err)
	require.Len(t, scores, 3, "等长对齐")
	assert.False(t, scores[0].Exists, "未曝光")
	assert.True(t, scores[1].Exists, "已曝光")
	assert.False(t, scores[2].Exists, "未曝光")
	assert.GreaterOrEqual(t, scores[1].Score, float64(before))
	assert.LessOrEqual(t, scores[1].Score, float64(after))

	// Filter 薄包装：Exists ⇔ 已曝光
	seen, err := s.Filter(ctx, 1, []int64{1, 2, 3})
	require.NoError(t, err)
	assert.Equal(t, []bool{false, true, false}, seen)

	// 空集 no-op
	scores, err = s.Scores(ctx, 1, nil)
	require.NoError(t, err)
	assert.Empty(t, scores)
}

// TestSeenMarkRefresh 复推重记刷新曝光时刻（轮换基础：刚复推的 LRS 序沉底）
func TestSeenMarkRefresh(t *testing.T) {
	s := newSeen(30 * 24 * time.Hour)
	ctx := context.Background()

	require.NoError(t, s.Mark(ctx, 1, []int64{1}))
	first, err := s.Scores(ctx, 1, []int64{1})
	require.NoError(t, err)

	time.Sleep(2 * time.Millisecond)
	require.NoError(t, s.Mark(ctx, 1, []int64{1})) // 复推重记
	second, err := s.Scores(ctx, 1, []int64{1})
	require.NoError(t, err)
	assert.Greater(t, second[0].Score, first[0].Score, "重记刷新曝光时刻")
}

// TestSeenTrimWindow 去重窗口滚动：窗口外旧账出列（重复推荐窗口外内容可接受——已出热池窗口）
func TestSeenTrimWindow(t *testing.T) {
	s := newSeen(50 * time.Millisecond)
	ctx := context.Background()

	require.NoError(t, s.Mark(ctx, 1, []int64{1}))
	time.Sleep(60 * time.Millisecond)
	require.NoError(t, s.Mark(ctx, 1, []int64{2})) // 触发滚动清理（1 号出窗）

	seen, err := s.Filter(ctx, 1, []int64{1, 2})
	require.NoError(t, err)
	assert.Equal(t, []bool{false, true}, seen, "1 号出窗后可再次推荐")
}
