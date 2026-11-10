package poller

import (
	"time"

	"github.com/jackc/pgx/v5"
)

// outboxNotifyChannel LISTEN 频道名，必须与 sql/011_outbox_notify_trigger.sql 中
// pg_notify 的频道一致（事实来源在 SQL 迁移，此处仅镜像）
const outboxNotifyChannel = "outbox"

// listenLoop outbox 插入事件监听（LISTEN/NOTIFY 唤醒）常驻协程。
//
// 通知是易失的（断连即丢、无监听者即丢），这里只当"唤醒闹钟"：丢通知无损正确性——
// ticker 兜底轮询照常扫描 out_box_entries（事实来源永远是表）。
// LISTEN 是会话级的，必须用专用 pgx 连接（GORM 池每次查询可能换连接，不能承载 LISTEN）；
// 断线按指数退避重连并重新 LISTEN，重连窗口内退回 ticker 兜底。
func (p *OutBoxPoller) listenLoop() {
	backoff := time.Second
	const maxBackoff = 30 * time.Second

	for {
		err := p.listenOnce()
		if p.ctx.Err() != nil {
			return // 正常关停
		}
		p.log.Warn("outbox notify listener disconnected, falling back to ticker",
			"channel", outboxNotifyChannel, "error", err, "retry_in", backoff)
		select {
		case <-p.ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// listenOnce 建立专用连接并 LISTEN，循环收取通知并唤醒 worker；出错或关停返回。
// ready 日志是排障锚点：唤醒没生效先确认这条日志在不在（在 = 通路通，不在 = 查连接/触发器）。
func (p *OutBoxPoller) listenOnce() error {
	conn, err := pgx.Connect(p.ctx, p.notifyURL)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(p.ctx) }()

	if _, err = conn.Exec(p.ctx, "LISTEN "+outboxNotifyChannel); err != nil {
		return err
	}
	p.log.Info("outbox notify listener ready", "channel", outboxNotifyChannel)

	for {
		if _, err = conn.WaitForNotification(p.ctx); err != nil {
			return err
		}
		p.broadcastWake()
	}
}

// broadcastWake 唤醒全部 worker：每 worker 一个 cap=1 信号槽，非阻塞塞入。
// 槽满说明该 worker 尚未取走上一信号（已排队或处理中），本次唤醒自然合并——突发插入不风暴
func (p *OutBoxPoller) broadcastWake() {
	for _, ch := range p.wakeChans {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}
