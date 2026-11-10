package poller

import (
	"context"
	"log/slog"
	"net/url"
	"testing"
	"time"

	"rednote/test/testdb"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// 唤醒通路（LISTEN/NOTIFY）集成测试：依赖真实 PostgreSQL（testdb 克隆库，含触发器迁移）。
// 基座把 ticker 拉满 1h——不可能触发，观测到的唤醒信号只能来自 NOTIFY 通路；
// 且不注入 MQ/不跑 drain，只观测 wakeChans（drain 是既有 ticker 路径，行为未变）。

// newNotifyPoller 构造唤醒通路测试基座：克隆库 + 专用 LISTEN 协程（挂在 wg 上，cleanup 收尾）
func newNotifyPoller(t *testing.T) *OutBoxPoller {
	t.Helper()
	db := testdb.Setup(t)

	// LISTEN 需要独立 pgx 连接：由 testdb.DSN() 改库名为克隆库得到连接串
	u, err := url.Parse(testdb.DSN())
	require.NoError(t, err)
	var dbName string
	require.NoError(t, db.Raw("SELECT current_database()").Scan(&dbName).Error)
	u.Path = "/" + dbName

	ctx, cancel := context.WithCancel(context.Background())
	p := &OutBoxPoller{
		DB:        db,
		log:       slog.Default(),
		notifyURL: u.String(),
		wakeChans: []chan struct{}{make(chan struct{}, 1)},
		ctx:       ctx,
		cancel:    cancel,
	}
	p.wg.Go(p.listenLoop)
	t.Cleanup(func() {
		cancel()
		p.wg.Wait()
	})
	return p
}

// insertOutbox 插入一条 outbox 行（触发 AFTER INSERT → pg_notify('outbox')）
func insertOutbox(t *testing.T, db *gorm.DB, id int64) {
	t.Helper()
	require.NoError(t, db.Exec(`INSERT INTO out_box_entries
		(id, created_at, updated_at, trace_id, subject, send_at, payload, status, retry_count)
		VALUES (?, 0, 0, 'test-trace', 'test.subject', 0, '\x00'::bytea, 0, 0)`, id).Error)
}

// waitWake 等待唤醒信号，超时返回 false
func waitWake(p *OutBoxPoller, d time.Duration) bool {
	select {
	case <-p.wakeChans[0]:
		return true
	case <-time.After(d):
		return false
	}
}

// warmupListener 补插式预热：反复插入直到收到唤醒，返回下一个可用 id。
// LISTEN 注册晚于插入时通知会丢（易失），建连窗口内靠补插打通并确认通路就绪
func warmupListener(t *testing.T, p *OutBoxPoller, startID int64) int64 {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	id := startID
	for ; time.Now().Before(deadline); id++ {
		insertOutbox(t, p.DB, id)
		if waitWake(p, 250*time.Millisecond) {
			return id + 1
		}
	}
	t.Fatal("预热唤醒超时：LISTEN/NOTIFY 通路未生效（查触发器/专用连接）")
	return 0
}

// TestOutboxNotifyWakeup 插入即唤醒：触发器 → 提交投递 → LISTEN → 广播全链路
func TestOutboxNotifyWakeup(t *testing.T) {
	p := newNotifyPoller(t)

	nextID := warmupListener(t, p, 1001)

	// 就绪后的唤醒时延远小于 ticker（1h），可证明走的是唤醒通路
	start := time.Now()
	insertOutbox(t, p.DB, nextID)
	require.True(t, waitWake(p, 2*time.Second), "插入后未被唤醒")
	t.Logf("唤醒时延 %v", time.Since(start))
}

// TestOutboxNotifyCoalesce 同事务批量插入只唤醒一次：
// PG 同事务同频道通知合并为一条 + wake 槽 cap=1 二次合并——突发插入不风暴
func TestOutboxNotifyCoalesce(t *testing.T) {
	p := newNotifyPoller(t)

	warmupListener(t, p, 2000) // 预热，不计数

	require.NoError(t, p.DB.Transaction(func(tx *gorm.DB) error {
		for i := range 50 {
			insertOutbox(t, tx, int64(2100+i))
		}
		return nil
	}))

	assert.True(t, waitWake(p, 2*time.Second), "批量插入未被唤醒")
	assert.False(t, waitWake(p, 300*time.Millisecond), "批量插入被逐行唤醒（通知合并失效）")
}

// TestOutboxNotifyReconnect LISTEN 连接被杀后自动重连恢复唤醒
func TestOutboxNotifyReconnect(t *testing.T) {
	p := newNotifyPoller(t)

	nextID := warmupListener(t, p, 4001)

	// 杀掉 LISTEN 专用后端（模拟断连）→ 指数退避重连（首档 1s）
	require.NoError(t, p.DB.Exec(
		`SELECT pg_terminate_backend(pid) FROM pg_stat_activity
		 WHERE datname = current_database() AND query ILIKE 'LISTEN%'`).Error)

	// 断连窗口内的通知是易失的（丢通知由 ticker 兜底，不在本测范围）；
	// 重连完成后由新的插入触发唤醒——轮询补插直到唤醒或超时
	deadline := time.Now().Add(8 * time.Second)
	woken := false
	for id := nextID; time.Now().Before(deadline) && !woken; id++ {
		insertOutbox(t, p.DB, id)
		woken = waitWake(p, 250*time.Millisecond)
	}
	assert.True(t, woken, "LISTEN 连接被杀后未恢复唤醒")
}

// TestOutboxNotifyKillSwitch wake_disabled（notifyURL 空）不起监听：插入不产生唤醒信号，行为即纯 ticker 轮询
func TestOutboxNotifyKillSwitch(t *testing.T) {
	db := testdb.Setup(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	p := &OutBoxPoller{
		DB:        db,
		log:       slog.Default(),
		notifyURL: "", // wake_disabled：不启动 listenLoop
		wakeChans: []chan struct{}{make(chan struct{}, 1)},
		ctx:       ctx,
		cancel:    cancel,
	}

	insertOutbox(t, db, 3001)
	assert.False(t, waitWake(p, 600*time.Millisecond), "wake_disabled 时不应有唤醒信号")
}

// TestBroadcastWakeCoalesce 单元语义：cap=1 信号槽的合并与逐 worker 广播
func TestBroadcastWakeCoalesce(t *testing.T) {
	w1, w2 := make(chan struct{}, 1), make(chan struct{}, 1)
	p := &OutBoxPoller{wakeChans: []chan struct{}{w1, w2}}

	for range 5 {
		p.broadcastWake() // 连发 5 次
	}

	// 每个 worker 各收到恰好 1 个信号（cap=1 合并），且都收到了（广播非单发）
	assert.Len(t, w1, 1)
	assert.Len(t, w2, 1)

	// 取走后可以再次被唤醒
	<-w1
	p.broadcastWake()
	assert.Len(t, w1, 1)
}
