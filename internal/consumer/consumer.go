package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"rednote/packages/defaults"
	"rednote/packages/logger"
	"rednote/packages/mq"
	"rednote/packages/trace"
	"runtime/debug"
	"time"

	"google.golang.org/protobuf/proto"
)

// Consumer 消费者公共基座：消息中间件依赖 + 生命周期上下文 + 运行参数。
// 业务依赖（Repo/S3/Dedup/搜索引擎等）由各消费者自持，不入基座
type Consumer struct {
	MQ  mq.MQClient
	log *slog.Logger

	name       string
	maxRetry   int
	workingDir string
	// handleTimeout 单条消息处理超时（防单条挂死阻塞消息循环），<=0 不限制
	handleTimeout time.Duration

	ctx    context.Context
	cancel context.CancelFunc
}

const (
	ACK   = true
	RETRY = false
)

// newConsumer 构造消费者基座（生命周期上下文与公共依赖收敛，消除各消费者构造样板）。
// workingDir 为空则 Start 时跳过目录准备；handleTimeout <=0 用默认 30s（单条消息处理超时）
func newConsumer(name string, maxRetry int, workingDir string, handleTimeout time.Duration,
	mqClient mq.MQClient, lf logger.LoggerFactory, loggerName string) Consumer {
	ctx, cancel := context.WithCancel(context.Background())
	if handleTimeout <= 0 {
		handleTimeout = defaults.RPCConsumerTimeout
	}
	if maxRetry <= 0 {
		maxRetry = defaults.MaxRetry
	}
	return Consumer{
		MQ:  mqClient,
		log: lf.GetLoggerOf(loggerName),

		name:          name,
		maxRetry:      maxRetry,
		workingDir:    workingDir,
		handleTimeout: handleTimeout,

		ctx:    ctx,
		cancel: cancel,
	}
}

// MessageLoop 泛型消息循环：P 为 oneof 外层 proto 消息（*postv1.PostMessage 等）。
// 模板方法：HandleMessage（header/trace/panic 兜底/unmarshal/结果日志/投递确认）与
// Start/Close 生命周期全部收敛于此；子类只提供 dispatch（oneof type switch → 业务 handler），
// 业务 handler 的错误分类语义：ACK = 非法数据丢弃、RETRY = 瞬时错误重投（见 ParseMessageID 等工具）。
type MessageLoop[P proto.Message] struct {
	Consumer
	subject  string
	newMsg   func() P
	dispatch func(ctx context.Context, m P, messageID string) (ack bool, err error)
	done     <-chan struct{}
}

// NewMessageLoop 创建消息循环。subject 用于日志；实际订阅按消费组名称选择队列。
// dispatch 为业务分发（oneof type switch）；messageID 用于消费端幂等。
func NewMessageLoop[P proto.Message](base Consumer, subject string,
	newMsg func() P, dispatch func(ctx context.Context, m P, messageID string) (ack bool, err error)) *MessageLoop[P] {
	return &MessageLoop[P]{Consumer: base, subject: subject, newMsg: newMsg, dispatch: dispatch}
}

// deliveredKey 投递序号在 ctx 中的键（At-least-once 语义下消息第几次投递，1=首次）
type deliveredKey struct{}

// withDelivered 把应用投递序号注入 ctx，供 handler 在重试耗尽时处理业务终态。
func withDelivered(ctx context.Context, attempt uint64) context.Context {
	if attempt == 0 {
		return ctx
	}
	return context.WithValue(ctx, deliveredKey{}, attempt)
}

// DeliveredFrom 取本条消息的投递序号（未注入时视同首次投递——保守不判耗尽）
func DeliveredFrom(ctx context.Context) uint64 {
	if v, ok := ctx.Value(deliveredKey{}).(uint64); ok {
		return v
	}
	return 1
}

// HandleMessage 解析并处理投递。只把确认/重试/死信操作失败返回给订阅，以便重建消费通道。
func (l *MessageLoop[P]) HandleMessage(msg mq.Delivery) (settleErr error) {
	traceID := msg.Header(defaults.TraceIDKey)
	sendAt := msg.Header(defaults.SendAtKey)
	id := msg.Header(defaults.MessageIDKey)
	ctx := withDelivered(trace.WithTraceID(l.ctx, traceID), msg.Attempt())
	l.log.Info("message received", "name", l.name, "id", id)

	settling := false
	defer func() {
		if r := recover(); r != nil {
			l.log.Error("panic occurred", "trace_id", traceID, "send_at", sendAt, "id", id, "error", r, "stack", debug.Stack())
			// 若结算本身 panic，结果未知；交由订阅关闭通道，不再重复结算同一投递。
			if settling {
				settleErr = fmt.Errorf("message settlement panicked: %v", r)
				return
			}
			settleErr = l.retryOrDeadLetter(ctx, msg, "handler_panic")
		}
	}()

	m := l.newMsg()
	if err := proto.Unmarshal(msg.Data(), m); err != nil {
		l.log.Error("failed to unmarshal message", "id", id, "trace_id", traceID, "send_at", sendAt, "error", err)
		settling = true
		return msg.DeadLetter(ctx, "invalid_protobuf")
	}

	// 单条消息处理超时（防挂死阻塞消息循环）：超时 → dispatch 内 DeadlineExceeded → RETRY 重投；
	// handleTimeout <=0 不限制（直接构造的测试基座不注入）
	dctx := ctx
	if l.handleTimeout > 0 {
		var cancel context.CancelFunc
		dctx, cancel = context.WithTimeout(ctx, l.handleTimeout)
		defer cancel()
	}
	ack, err := l.dispatch(dctx, m, id)
	msgType := oneofCaseName(m)
	if err != nil {
		l.log.Error("failed to handle message",
			"id", id,
			"type", msgType,
			"trace_id", traceID,
			"send_at", sendAt,
			"error", err,
		)
	} else {
		l.log.Info("successfully handled message",
			"id", id,
			"type", msgType,
			"trace_id", traceID,
			"send_at", sendAt,
		)
	}

	settling = true
	if ack {
		return msg.Ack()
	}
	return l.retryOrDeadLetter(ctx, msg, "attempts_exhausted")
}

func (l *MessageLoop[P]) retryOrDeadLetter(ctx context.Context, msg mq.Delivery, reason string) error {
	if l.maxRetry > 0 && DeliveredFrom(ctx) >= uint64(l.maxRetry) {
		return msg.DeadLetter(ctx, reason)
	}
	return msg.RetryAfter(ctx, retryDelay(ctx))
}

// Start 准备工作目录并启动指定消费组。
func (l *MessageLoop[P]) Start() {
	l.log.Info("starting consumer...", "name", l.name, "subject", l.subject)
	if l.workingDir != "" {
		if err := os.MkdirAll(l.workingDir, 0755); err != nil {
			l.log.Error("failed to create working directory", "error", err)
			panic(err)
		}
	}

	done, err := l.MQ.Subscribe(l.ctx, l.name, l.HandleMessage)
	if err != nil {
		panic(fmt.Errorf("start consumer %q: %w", l.name, err))
	}
	l.done = done
	l.log.Info("consumer started", "name", l.name)
}

// Close 停止拉取并等待当前消费通道释放。
func (l *MessageLoop[P]) Close() {
	l.cancel()
	if l.done != nil {
		<-l.done
	}
}

// retryDelay 取本次失败后的退避时长：首次失败等 1s，超出长度沿用最后一个值。
func retryDelay(ctx context.Context) time.Duration {
	bo := defaults.ConsumerRetryBackOff
	idx := min(max(int(DeliveredFrom(ctx))-1, 0), len(bo)-1)
	return bo[idx]
}

// oneofCaseName 取 oneof case 的短名（proto 字段名，如 "audit_post"）作日志类型标识
func oneofCaseName(m proto.Message) string {
	rm := m.ProtoReflect()
	oneofs := rm.Descriptor().Oneofs()
	for i := 0; i < oneofs.Len(); i++ {
		if f := rm.WhichOneof(oneofs.Get(i)); f != nil {
			return string(f.Name())
		}
	}
	return "unknown"
}
