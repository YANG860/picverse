package poller

import (
	"context"
	"log/slog"
	"rednote/config"
	common "rednote/internal/common/models"
	commonv1 "rednote/internal/common/v1"
	"rednote/packages/logger"
	"rednote/packages/mq"
	"rednote/packages/trace"
	"runtime/debug"
	"sync"
	"time"

	"gorm.io/gorm"
)

type OutBoxPoller struct {
	DB *gorm.DB
	MQ mq.MQClient

	Repo commonv1.OutBoxRepository

	log *slog.Logger
	wg  sync.WaitGroup

	workers        int
	interval       time.Duration
	publishTimeout time.Duration

	ticker    *time.Ticker
	batchSize int

	ctx    context.Context
	cancel context.CancelFunc
}

func NewPoller(cfg *config.Config, db *gorm.DB, mq mq.MQClient, lf logger.LoggerFactory, repo commonv1.OutBoxRepository) *OutBoxPoller {
	ctx, cancel := context.WithCancel(context.Background())

	return &OutBoxPoller{
		DB:   db,
		MQ:   mq,
		Repo: repo,

		log: lf.GetLoggerOf("poller"),
		wg:  sync.WaitGroup{},

		workers:        cfg.Poller.Workers,
		interval:       cfg.Poller.Interval,
		publishTimeout: cfg.Poller.PublishTimeout,
		batchSize:      cfg.Poller.BatchSize,

		ticker: time.NewTicker(cfg.Poller.Interval),

		ctx:    ctx,
		cancel: cancel,
	}
}

func (p *OutBoxPoller) Start() {
	p.log.InfoContext(p.ctx, "poller starting")
	for i := 0; i < p.workers; i++ {
		p.wg.Go(p.Work)
	}
	/* go func() {
		for range time.NewTicker(10 * time.Second).C {
			p.log.Info("poller  running")
		}
	}() */
}

func (p *OutBoxPoller) Close() {
	p.log.InfoContext(p.ctx, "poller stopping")
	// 先取消 context 让 worker 退出循环，再停 ticker，最后等 worker 收尾
	p.cancel()
	p.ticker.Stop()
	p.wg.Wait()
}

// Work 出箱 worker：ticker 到期执行一轮 drain，消息投递时延为 interval 量级。
func (p *OutBoxPoller) Work() {

	defer func() {
		if r := recover(); r != nil {
			p.log.Error("panic recovered", "level", "fatal", "error", r, "stack", debug.Stack())
		}
	}()

	for {
		select {
		case <-p.ctx.Done():
			return
		case <-p.ticker.C:
		}

		p.drain()
	}
}

// drain 一轮出箱投递：单事务内 Poll 认领一批（FOR UPDATE SKIP LOCKED）→ dispatch 发送 →
// 失败累加重试计数、broker 确认成功才置 DONE。确认后事务提交失败仍可能重发，由消费端幂等兜底。
func (p *OutBoxPoller) drain() {
	affected := 0
	err := p.DB.Transaction(func(tx *gorm.DB) error {

		entries, err := p.Repo.WithTX(tx).Poll(p.ctx, p.batchSize)
		if err != nil {
			return err
		}
		affected = len(entries)

		successes, failures := p.dispatch(p.ctx, entries)

		err = p.Repo.WithTX(tx).AddEntryRetryCount(p.ctx, failures)
		if err != nil {
			return err
		}

		err = p.Repo.WithTX(tx).SetEntryStatusDone(p.ctx, successes)
		if err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		p.log.Error("failed to process entries", "error", err)
	} else if affected > 0 {
		p.log.Info("entries processed successfully", "count", affected)
	}
}

func (p *OutBoxPoller) sendMsg(ctx context.Context, msgEntry *common.OutBoxEntry) error {
	return p.MQ.Send(trace.WithTraceID(ctx, msgEntry.TraceID), &mq.MQMessage{
		ID:      msgEntry.ID,
		Subject: msgEntry.Subject,
		SendAt:  msgEntry.SendAt,
		Header:  msgEntry.Header,
		PayLoad: msgEntry.Payload,
	})
}

func (p *OutBoxPoller) dispatch(ctx context.Context, entries []*common.OutBoxEntry) (successes []int64, failures []int64) {

	type result struct {
		id  int64
		err error
	}

	results := make(chan result, len(entries))
	ctx, cancel := context.WithTimeout(ctx, p.publishTimeout)
	defer cancel()
	wg := sync.WaitGroup{}

	for _, e := range entries {
		wg.Go(func() {
			err := p.sendMsg(ctx, e)
			results <- result{
				id:  e.ID,
				err: err,
			}
		})
	}

	wg.Wait()
	close(results)

	for result := range results {
		if result.err != nil {
			p.log.Error("failed to publish message", "id", result.id, "error", result.err)
			failures = append(failures, result.id)
		} else {
			p.log.Info("message published successfully", "id", result.id)
			successes = append(successes, result.id)
		}
	}

	return
}
