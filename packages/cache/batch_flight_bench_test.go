package cache_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"rednote/packages/cache"
)

// benchFetch 即时返回的取数（把压力全留给锁与簿记路径）
func benchFetch(ctx context.Context, keys []int) (map[int]int, error) {
	out := make(map[int]int, len(keys))
	for _, k := range keys {
		out[k] = k
	}
	return out, nil
}

// BenchmarkBatchFlight_Do 并发登记吞吐（per-key 合并的锁竞争画像）：
// 每次 Do 8 个 key（模拟 feed 页），key 空间 256（高重叠，大量 join 路径）。
//   go test -bench BenchmarkBatchFlight_Do -mutexprofile=mutex.out ./packages/cache/
//   go tool pprof -top mutex.out
func BenchmarkBatchFlight_Do(b *testing.B) {
	bf := cache.NewBatchFlight[int, int](8, 500, time.Second, benchFetch)
	defer bf.Close()
	ctx := context.Background()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			keys := make([]int, 8)
			for j := range keys {
				keys[j] = (i*8 + j) % 256
			}
			i++
			if _, err := bf.Do(ctx, keys); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkBatchFlight_DoRealistic fetch 含 1ms DB 往返（贴近生产）：
// 锁成本被回源摊薄后的真实竞争画像。
func BenchmarkBatchFlight_DoRealistic(b *testing.B) {
	slow := func(ctx context.Context, keys []int) (map[int]int, error) {
		time.Sleep(time.Millisecond)
		out := make(map[int]int, len(keys))
		for _, k := range keys {
			out[k] = k
		}
		return out, nil
	}
	bf := cache.NewBatchFlight[int, int](8, 500, time.Second, slow)
	defer bf.Close()
	ctx := context.Background()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			keys := make([]int, 8)
			for j := range keys {
				keys[j] = (i*8 + j) % 256
			}
			i++
			if _, err := bf.Do(ctx, keys); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkBatchFlight_DoNoOverlap key 空间无限（几乎全 miss 回源，join 路径少，
// 登记+认领+resolve 全程走）：对照锁成本上界。
func BenchmarkBatchFlight_DoNoOverlap(b *testing.B) {
	bf := cache.NewBatchFlight[int, int](8, 500, time.Second, benchFetch)
	defer bf.Close()
	ctx := context.Background()

	var seq atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			base := int(seq.Add(1) * 8)
			keys := make([]int, 8)
			for j := range keys {
				keys[j] = base + j
			}
			if _, err := bf.Do(ctx, keys); err != nil {
				b.Fatal(err)
			}
		}
	})
}
