package cache

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"rednote/packages/defaults"
)

// FetchFunc 批量取数函数：keys 已去重；返回 map 中缺 key 表示"确认不存在"（非错误，
// 调用方按空哨兵口径处理）；返回 error 表示整批失败（错误整批共享）。
// fetch 于构造时绑定（实例内单源、只读）：避免运行期替换的读写竞态与"以谁为准"的语义漂移。
type FetchFunc[K comparable, V any] func(ctx context.Context, keys []K) (map[K]V, error)

// ErrClosed Close 之后 Do 的返回错误
var ErrClosed = errors.New("batchflight: closed")

// 参数默认值以 packages/defaults 为准（config 字段 <= 0 回退 defaults.CacheFlight*），
// 单一默认值来源。


// call 单 key 合并点：多个并发调用者共享一次回源结果。
// done 关闭时 val/ok/err 已就绪（字段写入先于 close，close 建立 happens-before，等待者无竞态读取）。
type call[V any] struct {
	done    chan struct{}
	batched bool // 已被某 worker 认领（在途）；false = 待取（Close 只 fail 待取的）
	val     V
	ok      bool // fetch 结果中存在该 key（DB 确认存在）
	err     error
}

// BatchFlight 批量合并回源（防击穿）：per-key 合并 + 在途批合并，零等待（不做时间窗口）。
//
// 合并与取数解耦：
//   - 合并点是 key（call 表）：任意并发调用重叠的 key 只回源一次——等待者挂到同一 call；
//   - 取数是批（常驻 worker 池）：worker 把待取 key 打成至多 maxBatchSize 的一批一次 fetch，
//     在途并发批数 ≤ maxWorkers（K-worker）。
//
// K 调参的得失：K=1 = 串行波（攒批最优、批最大合并率最高），但有队头阻塞——一个慢批
// 拖住后续所有 key（等待者 ctx 超时即真实失败）；调大 K 消除队头阻塞、吞吐天花板 ×K，
// 代价是凑批变小（合并率下降）、DB 并发放大。SetConcurrency 运行时可调：对后续认领生效，
// 在途批不打断（在途批照常完成，见 runFetch）。
//
// 语义契约：
//   - 错误整批共享：批查询失败 → 该批所有 key 的等待者拿到同一 error（上抛，非降级）；
//   - 缺 key = 确认不存在（ok=false），非错误——调用方按空哨兵口径处理；
//   - 结果对象跨等待者共享、只读（调用方拷贝组装）；
//   - 发起者取消不掀翻共享查询（fetch 以实例 ctx 派生 + 自带超时）；
//   - 不可毒化：fetch 超时/panic/worker 意外 panic 均保证 call 按期 resolve、名额归还、
//     池容量不衰减（看门狗 + 替补 worker，摘表为所有权凭证，无二次 close）；
//   - 不缓存结果：只合并并发未命中，回填缓存由调用方（cache-aside）负责。
//
// 不做时间窗口合并：认领取"此刻恰好待取"的 key，不为凑包加延迟。
type BatchFlight[K comparable, V any] struct {
	mu       sync.Mutex
	calls    map[K]*call[V] // 未 resolve 的合并点（待取 + 在途都在表里）
	pending  []K            // 待取队列（FIFO；认领时按 maxBatchSize 切批）
	closed   bool
	poolsize int // 当前 worker 池容量（SetConcurrency 只增不减）
	maxBatch int // 单批 key 数上限

	fetch   FetchFunc[K, V] // 构造时绑定，只读
	timeout time.Duration   // 单批 fetch 超时（SetTimeout 可调，mu 保护）
	notify  chan struct{}   // 唤醒信号（cap 1，合并）
	sem     *DynSem         // 动态并发上限
	ctx     context.Context
	cancel  context.CancelFunc

	batches, claimed, fetched, joined atomic.Int64 // 观测计数（原子读写，Stats 免大锁）

	workers int // 当前 worker 协程数（含替补；mu 保护，超容自收缩）
}

// FlightStats 合并观测计数（命中率分析/测试断言用）。
//   - Batches：批次数；
//   - Claimed：被 worker 认领送去 fetch 的 key 数（批内无重复）；
//   - Fetched：fetch 实际返回的 key 数（缺 key = 确认不存在，不计入）；
//   - Joined：复用已有合并点的登记次数（含请求内重复 key；map 登记天然去重）；
//   - Pending：当前待取 key 数（持续增长 = 回源供不上，吞吐天花板信号，考虑调大 K）。
type FlightStats struct {
	Batches int64
	Claimed int64
	Fetched int64
	Joined  int64
	Pending int
}

// NewBatchFlight 创建批量合并回源器：
//   - maxWorkers：并发批上限 K，兼 worker 池初始容量（<= 0 回退 defaults.CacheFlightWorkers）；
//   - maxBatchSize：单批 key 数上限，积压自动切分多批（<= 0 回退 defaults.CacheFlightBatchSize）；
//   - fetchTimeout：单批 fetch 超时（<= 0 回退 defaults.CacheFlightTimeout），防挂死毒化底线；
//   - fetch：取数函数，构造时绑定（实例内单源）。
func NewBatchFlight[K comparable, V any](
	maxWorkers, maxBatchSize int,
	fetchTimeout time.Duration,
	fetch FetchFunc[K, V],
) *BatchFlight[K, V] {
	if maxWorkers <= 0 {
		maxWorkers = defaults.CacheFlightWorkers
	}
	if maxBatchSize <= 0 {
		maxBatchSize = defaults.CacheFlightBatchSize
	}
	if fetchTimeout <= 0 {
		fetchTimeout = defaults.CacheFlightTimeout
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &BatchFlight[K, V]{
		calls:    make(map[K]*call[V], 64), // 预分配：避免突发增长的 rehash 尖峰
		pending:  make([]K, 0, 64),
		poolsize: maxWorkers,
		workers:  maxWorkers,
		maxBatch: maxBatchSize,
		fetch:    fetch,
		timeout:  fetchTimeout,
		notify:   make(chan struct{}, 1),
		sem:      NewDynSem(maxWorkers),
		ctx:      ctx,
		cancel:   cancel,
	}
	for i := 0; i < maxWorkers; i++ {
		go b.runWorker()
	}
	return b
}

// Do 合并回源：返回 map 含 fetch 确认存在的 key（值共享只读）；
// 确认不存在的 key 不在 map 中（无 error）；批失败返回 error；Close 后返回 ErrClosed。
// 空 keys 不触 fetch，直接返回空 map（重复 key 无需去重：map 登记即去重，
// 重复 key 命中已有合并点走 join 分支，pending/fetch 永远无重复）。
//
// 语义：全成或错。跨批部分失败时（不同 key 被不同批认领，其中一批失败），整体返回 error，
// 已成功 key 的结果被丢弃——cache-aside 场景通常可接受（失败重试）。
// 若需"尽力而为"（部分成功也返回），用 DoBestEffort。
//
// ctx 仅控制本调用等待；不传递给 fetch（共享查询不受单个发起者取消影响）。
func (b *BatchFlight[K, V]) Do(ctx context.Context, keys []K) (map[K]V, error) {
	out, err := b.DoBestEffort(ctx, keys)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// DoBestEffort 与 Do 相同，但跨批部分失败时返回已成功 key 的结果 + 首个 error。
// 注意：返回的 map 可能非空且 err 非 nil。调用方应视为"部分成功"。
//
// ctx 仅控制本调用等待；不传递给 fetch。
func (b *BatchFlight[K, V]) DoBestEffort(ctx context.Context, keys []K) (map[K]V, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return map[K]V{}, nil
	}

	// ── 阶段 1：登记合并点（单次加锁；无需请求内去重——map 登记即去重）──
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrClosed
	}
	var myBuf [32]*call[V]
	my := myBuf[:0] // 小批上栈（≤32 零堆分配）；大批 append 自然降级堆
	newKeys := 0
	for _, k := range keys {
		c, ok := b.calls[k]
		if !ok {
			c = &call[V]{done: make(chan struct{})}
			b.calls[k] = c
			b.pending = append(b.pending, k)
			newKeys++
		} else {
			b.joined.Add(1) // 含请求内重复 key（统计口径见 FlightStats.Joined）
		}
		my = append(my, c)
	}
	b.mu.Unlock()

	// 有新 key → 唤醒一个 worker（notify cap 1 自然合并）
	if newKeys > 0 {
		b.wake()
	}

	// ── 阶段 2：等待自己的 call（重复 key 等同一 call 多次，无害）──
	out := make(map[K]V, len(keys))
	var firstErr error
	for i, k := range keys {
		c := my[i]
		// 先无阻塞探 done 再 select：done 与 ctx 同时就绪时 select 随机挑，
		// 否则结果已就绪却可能误报 ctx 错误
		select {
		case <-c.done:
		default:
			select {
			case <-c.done:
			case <-ctx.Done():
				return out, ctx.Err()
			}
		}
		if c.err != nil {
			if firstErr == nil {
				firstErr = c.err
			}
			continue // 尽力而为：继续收集其它 key
		}
		if c.ok {
			out[k] = c.val
		}
	}
	return out, firstErr
}

// Close 关闭：拒绝新 Do（ErrClosed）；待取 call 以 ErrClosed resolve（等待者不悬挂），
// 在途批照常完成（fetch 自带超时兜底）后 worker 退出。幂等。
func (b *BatchFlight[K, V]) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	failed := make([]*call[V], 0)
	for k, c := range b.calls {
		if !c.batched { // 只 fail 待取的；在途批的 call 由其 worker 正常 resolve
			delete(b.calls, k)
			c.err = ErrClosed
			failed = append(failed, c)
		}
	}
	b.pending = nil
	b.cancel()
	b.mu.Unlock()
	for _, c := range failed {
		close(c.done)
	}
}

// SetConcurrency 运行时调整并发批上限（1 = 退回串行）。
// 对后续认领生效：在途批不打断（照常完成），仅新批受新上限约束。
// 先抬信号量上限再补 worker（顺序保证新 worker 立即可用）；worker 池只增不减
// （闲置 worker 在 select 上挂起，成本可忽略）。
func (b *BatchFlight[K, V]) SetConcurrency(n int) {
	if n < 1 {
		n = 1
	}
	b.sem.SetLimit(n)
	b.mu.Lock()
	for b.poolsize < n {
		b.poolsize++
		b.workers++
		go b.runWorker()
	}
	b.mu.Unlock()
}

// SetTimeout 运行时调整单批 fetch 超时（对后续批生效，在途批沿用启动时的超时）。
// n <= 0 忽略（保持原值）。
func (b *BatchFlight[K, V]) SetTimeout(n time.Duration) {
	if n <= 0 {
		return
	}
	b.mu.Lock()
	b.timeout = n
	b.mu.Unlock()
}

// wake 发一次唤醒信号（notify cap 1：已有未消费信号时自然合并）
func (b *BatchFlight[K, V]) wake() {
	select {
	case b.notify <- struct{}{}:
	default:
	}
}

// runWorker 常驻 worker：被 notify 唤醒即认领执行，Close 后退出。
// 失活保护在 claimAndRun 内（per-batch/per-worker 两层 recover），worker 循环不中断。
func (b *BatchFlight[K, V]) runWorker() {
	defer b.retireWorker() // 任何退出路径归还协程名额（workers--）
	for {
		select {
		case <-b.notify:
		case <-b.ctx.Done():
			return
		}
		if !b.claimAndRun() {
			return // 自收缩：无活可干且池超容（挂死归队的替补在此退出）
		}
	}
}

// retireWorker 归还协程名额（runWorker 退出路径统一收口）
func (b *BatchFlight[K, V]) retireWorker() {
	b.mu.Lock()
	b.workers--
	b.mu.Unlock()
}

// respawnWorker 自愈补一个替补 worker（看门狗接管挂死批次时调用，保池容量）；
// 滞留 worker 归队后空闲自收缩退出（见 claimAndRun），池不膨胀。
func (b *BatchFlight[K, V]) respawnWorker() {
	b.mu.Lock()
	b.workers++
	b.mu.Unlock()
	go b.runWorker()
}

// claimAndRun 抢并发槽 → 认领一批（至多 maxBatchSize）→ 执行。
// 返回 false = 自收缩退出（无活可干且池超容）；收缩只在空闲时发生——
// 刚消费的唤醒信号对应的活必先干完，不丢唤醒。
// 兜底链：fetchSafe 把 fetch panic 转整批错误 → 此处 recover 兜框架级意外
// （已认领的批以错误 resolve、名额由外层 defer 归还、worker 循环继续存活）。
func (b *BatchFlight[K, V]) claimAndRun() bool {
	// 空闲自收缩：无待取 key 且池超容（挂死归队的替补）才退出，有活先干完
	b.mu.Lock()
	if len(b.pending) == 0 {
		surplus := b.workers > b.poolsize
		b.mu.Unlock()
		return !surplus
	}
	b.mu.Unlock()

	b.sem.Acquire()
	// 名额按次归还：看门狗兜底路径先归还也不双发（原子闸门）
	var slotReleased atomic.Bool
	releaseOnce := func() {
		if slotReleased.CompareAndSwap(false, true) {
			b.sem.Release()
		}
	}
	defer releaseOnce()

	var batch []K
	var cs []*call[V]
	defer func() {
		if r := recover(); r != nil {
			// 框架级意外 panic：摘表所有权凭证保证不二次 close，call 不悬挂
			b.resolveCalls(batch, cs, nil, fmt.Errorf("batchflight: worker panic: %v", r))
		}
	}()

	// 认领待取 key（FIFO 切至多 maxBatchSize 一批；预查后到的登记已自带唤醒，无丢失）
	b.mu.Lock()
	if len(b.pending) == 0 {
		b.mu.Unlock()
		return true
	}
	n := min(len(b.pending), b.maxBatch)
	batch = append([]K(nil), b.pending[:n]...) // 拷贝：与后续 append 的 pending 解耦
	// 头部前移；队列清空时重置为 nil，避免底层数组滞留已消费 key（长跑内存滞留）
	if n == len(b.pending) {
		b.pending = nil
	} else {
		b.pending = b.pending[n:]
	}
	cs = make([]*call[V], len(batch))
	for i, k := range batch {
		c, ok := b.calls[k] // 不变式：pending 中的 key 必有未认领 call
		if !ok {
			// 防御：理论上不可达（Close 同步清 pending 与 calls）；置 nil 让 resolveCalls 跳过
			continue
		}
		cs[i] = c
		c.batched = true
	}
	more := len(b.pending) > 0
	timeout := b.timeout // 快照超时（在途批沿用启动时值，SetTimeout 不影响本批）
	b.batches.Add(1)
	b.claimed.Add(int64(len(batch)))
	b.mu.Unlock()

	if more {
		b.wake() // 批上限切分出余量 → 补一次唤醒（不丢工作、不串行排队）
	}

	b.runFetch(b.ctx, batch, cs, timeout, releaseOnce)
	return true
}

// resolveCalls 以"从表中摘除"为所有权凭证 resolve 一批 call：摘到者写结果并 close(done)，
// 摘不到（已被其它路径兜底）即跳过——杜绝二次 close / 结果写在 close 之后的竞态。
// err != nil 时错误整批共享；vals 缺 key 即确认不存在（ok=false）。
// 返回是否真正 resolve（摘到所有权）——看门狗据此决定是否补替补 worker。
func (b *BatchFlight[K, V]) resolveCalls(batch []K, cs []*call[V], vals map[K]V, err error) bool {
	b.mu.Lock()
	var ownedBuf [32]int
	owned := ownedBuf[:0] // 小批上栈（≤32 零堆分配）；大批 append 自然降级堆
	for i, k := range batch {
		if cs[i] == nil {
			continue
		}
		if cur, ok := b.calls[k]; ok && cur == cs[i] {
			delete(b.calls, k)
			owned = append(owned, i)
		}
	}
	b.mu.Unlock()

	if err == nil {
		b.fetched.Add(int64(len(vals)))
	}
	for _, i := range owned {
		if err != nil {
			cs[i].err = err
		} else {
			cs[i].val, cs[i].ok = vals[batch[i]]
		}
		close(cs[i].done)
	}
	return len(owned) > 0
}

// runFetch 执行单批取数并 resolve（正常路径零 goroutine：fetch 在 worker 内联执行）：
//   - 与取消隔离：fetch 从 base 剥离取消（WithoutCancel）再套超时——Close/worker 退出
//     不杀在途批（"在途批照常完成"语义），fetch 只受自身超时约束；
//   - 超时看门狗（time.AfterFunc，到点才起 goroutine）：fetch 不理会 ctx 挂死时按期
//     以错误 resolve（摘表所有权凭证保证与正常 resolve 竞争只生效一次），并补替补
//     worker 保池容量——滞留的本 worker 归队后自收缩退出，池不膨胀；
//   - panic 转错误：fetch panic → 整批共享 error，worker 存活。
//
// 超时错误用 %w 包 context.DeadlineExceeded，调用方可用 errors.Is(err, context.DeadlineExceeded) 判断。
func (b *BatchFlight[K, V]) runFetch(base context.Context, batch []K, cs []*call[V], timeout time.Duration, releaseOnce func()) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(base), timeout)
	defer cancel()

	watchdog := time.AfterFunc(timeout, func() {
		if b.resolveCalls(batch, cs, nil, fmt.Errorf("batchflight: fetch %d keys: %w", len(batch), context.DeadlineExceeded)) {
			releaseOnce()       // 释放滞留 worker 仍占着的并发名额
			b.respawnWorker() // 补替补，保池容量
		}
	})
	defer watchdog.Stop() // 未触发则取消；已触发则 noop（所有权已定）

	vals, err := b.fetchSafe(ctx, batch)
	b.resolveCalls(batch, cs, vals, err)
}

// fetchSafe 内联执行 fetch：panic 转整批错误（不杀 worker）
func (b *BatchFlight[K, V]) fetchSafe(ctx context.Context, keys []K) (vals map[K]V, err error) {
	defer func() {
		if r := recover(); r != nil {
			vals, err = nil, fmt.Errorf("batchflight: fetch panic: %v", r)
		}
	}()
	return b.fetch(ctx, keys)
}

// Stats 返回合并观测计数快照（计数原子读取，仅 Pending 需短锁）
func (b *BatchFlight[K, V]) Stats() FlightStats {
	b.mu.Lock()
	pending := len(b.pending)
	b.mu.Unlock()
	return FlightStats{
		Batches: b.batches.Load(),
		Claimed: b.claimed.Load(),
		Fetched: b.fetched.Load(),
		Joined:  b.joined.Load(),
		Pending: pending,
	}
}

// WatchStats 周期上报合并观测计数（观测驱动：分片/挂 flight 等 B 类优化的触发条件判定依据，
// 口径见 doc/packages/cache/cache.md 观测手册）。interval <= 0 或 report 为 nil 不启动。
// 上报在独立 goroutine 执行；Close 后退出（至多补一次已在途的上报）。
func (b *BatchFlight[K, V]) WatchStats(interval time.Duration, report func(FlightStats)) {
	if interval <= 0 || report == nil {
		return
	}
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-b.ctx.Done():
				return
			case <-t.C:
			}
			if b.ctx.Err() != nil {
				return
			}
			report(b.Stats())
		}
	}()
}

// DynSem 动态并发上限信号量：Acquire 阻塞至有名额；SetLimit 运行时调上限
// （调小自然收缩，调大唤醒增量名额）。
type DynSem struct {
	mu    sync.Mutex
	cond  *sync.Cond
	cur   int // 已占用名额
	limit int // 上限
}

// NewDynSem 创建动态信号量（limit < 1 置 1）
func NewDynSem(limit int) *DynSem {
	if limit < 1 {
		limit = 1
	}
	s := &DynSem{limit: limit}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// Acquire 占一个名额（阻塞至 cur < limit）
func (s *DynSem) Acquire() {
	s.mu.Lock()
	for s.cur >= s.limit {
		s.cond.Wait()
	}
	s.cur++
	s.mu.Unlock()
}

// Release 归还名额并唤醒一个等待者
func (s *DynSem) Release() {
	s.mu.Lock()
	s.cur--
	s.cond.Signal()
	s.mu.Unlock()
}

// SetLimit 调整上限（n < 1 置 1）：调大时按增量唤醒等待者。
// 调小只影响后续 Acquire（已在 Acquire 之后的调用不受影响）。
func (s *DynSem) SetLimit(n int) {
	if n < 1 {
		n = 1
	}
	s.mu.Lock()
	delta := n - s.limit
	s.limit = n
	s.mu.Unlock()
	if delta > 0 {
		for range delta {
			s.cond.Signal()
		}
	}
}

// dedupeKeys 已删除：无需请求内去重——map 登记（b.calls）即去重点，
// 重复 key 命中已有合并点走 join 分支，pending/fetch 永远无重复（见 DoBestEffort）。
