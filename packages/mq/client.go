package mq

import (
	"context"
	"fmt"
	"log/slog"
	"rednote/config"
	"rednote/gen/query"
	common "rednote/internal/common/models"
	"rednote/packages/defaults"
	"rednote/packages/logger"
	"rednote/packages/trace"
	"strconv"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"gorm.io/gorm"
)

// MQClient 隔离业务代码和底层消息队列协议。
type MQClient interface {
	// Send 立即发布并等待 broker 确认；不进入发件箱。
	Send(ctx context.Context, msg *MQMessage) error
	// SendTX 只写事务发件箱，由 Poller 在 SendAt 后发布。
	SendTX(ctx context.Context, msg *MQMessage, tx *gorm.DB) error
	// Subscribe 订阅一个消费组。取消 ctx 后，可等待 done 确认消费已停止。
	Subscribe(ctx context.Context, group string, handle func(Delivery) error) (done <-chan struct{}, err error)
	Close()
}

// Delivery 是一条需手动确认的消息。结算失败时应返回错误，让订阅释放未确认消息。
type Delivery interface {
	Data() []byte
	Header(key string) string
	Attempt() uint64
	Ack() error
	RetryAfter(ctx context.Context, delay time.Duration) error
	DeadLetter(ctx context.Context, reason string) error
}

const (
	brokerTimeout     = 5 * time.Second
	publishConcurrent = 8
)

type RabbitMQClient struct {
	url    string
	log    *slog.Logger
	groups []consumerGroup
	// 每个发布通道只等待一条消息，限制并发以免 Outbox 批量发送耗尽 AMQP channel。
	publishing chan struct{}

	mu     sync.Mutex
	conn   *amqp.Connection
	closed bool
}

var _ MQClient = (*RabbitMQClient)(nil)

// NewRabbitMQClient 延迟连接；仅写 Outbox 的服务不依赖 broker 在线。
func NewRabbitMQClient(cfg *config.Config, lf logger.LoggerFactory) (*RabbitMQClient, func()) {
	c := &RabbitMQClient{
		url:        cfg.RabbitMQ.URL,
		log:        lf.GetLoggerOf("rabbitmq"),
		groups:     consumerGroups(cfg.Consumer),
		publishing: make(chan struct{}, publishConcurrent),
	}
	return c, c.Close
}

func (c *RabbitMQClient) openChannel(ctx context.Context) (*amqp.Channel, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.closed {
		return nil, fmt.Errorf("RabbitMQ client is closed")
	}
	if c.conn == nil || c.conn.IsClosed() {
		if _, err := amqp.ParseURI(c.url); c.url == "" || err != nil {
			return nil, fmt.Errorf("invalid rabbitmq.url; expected an AMQP connection URI")
		}
		conn, err := amqp.DialConfig(c.url, amqp.Config{Dial: amqp.DefaultDial(brokerTimeout)})
		if err != nil {
			return nil, fmt.Errorf("connect to RabbitMQ: %w", err)
		}
		if err := c.ensureTopology(conn); err != nil {
			c.closeConnection(conn)
			return nil, fmt.Errorf("declare RabbitMQ topology: %w", err)
		}
		c.conn = conn
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.conn.Channel()
}

func (c *RabbitMQClient) Send(ctx context.Context, msg *MQMessage) error {
	if msg == nil || msg.ID <= 0 || msg.Subject == "" {
		return fmt.Errorf("cannot publish without a valid message ID and routing key")
	}
	headers := make(amqp.Table, len(msg.Header)+3)
	for k, v := range msg.Header {
		headers[k] = v
	}
	messageID := strconv.FormatInt(msg.ID, 10)
	headers[defaults.MessageIDKey] = messageID
	if traceID := trace.FromContext(ctx); traceID != "" {
		headers[defaults.TraceIDKey] = traceID
	}
	sendAt := msg.SendAt
	if sendAt == 0 {
		sendAt = time.Now().UnixMilli()
	}
	headers[defaults.SendAtKey] = strconv.FormatInt(sendAt, 10)
	headers[attemptHeader] = int64(1)

	err := c.publish(ctx, eventsExchange, msg.Subject, amqp.Publishing{
		Headers:      headers,
		ContentType:  "application/x-protobuf",
		DeliveryMode: amqp.Persistent,
		MessageId:    messageID,
		Body:         msg.PayLoad,
	})
	if err != nil {
		return fmt.Errorf("publish message %s to %q: %w", messageID, msg.Subject, err)
	}
	return nil
}

func (c *RabbitMQClient) publish(ctx context.Context, exchange, key string, msg amqp.Publishing) error {
	ctx, cancel := context.WithTimeout(ctx, brokerTimeout)
	defer cancel()
	select {
	case c.publishing <- struct{}{}:
		defer func() { <-c.publishing }()
	case <-ctx.Done():
		return ctx.Err()
	}

	ch, err := c.openChannel(ctx)
	if err != nil {
		return err
	}
	defer c.closeChannel(ch)
	returned := ch.NotifyReturn(make(chan amqp.Return, 1))
	confirmed := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("enable publisher confirms: %w", err)
	}
	if err := ch.PublishWithContext(ctx, exchange, key, true, false, msg); err != nil {
		return err
	}

	select {
	case ret, ok := <-returned:
		if !ok {
			return amqp.ErrClosed
		}
		return fmt.Errorf("unroutable message: %d %s", ret.ReplyCode, ret.ReplyText)
	case ack, ok := <-confirmed:
		if !ok {
			return amqp.ErrClosed
		}
		// RabbitMQ 先发 basic.return 后发 basic.ack；若两个通知都已入队，不能把 ACK 当成投递成功。
		select {
		case ret, ok := <-returned:
			if ok {
				return fmt.Errorf("unroutable message: %d %s", ret.ReplyCode, ret.ReplyText)
			}
		default:
		}
		if !ack.Ack {
			return fmt.Errorf("broker rejected publish")
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("publish outcome unknown: %w", ctx.Err())
	}
}

func (c *RabbitMQClient) SendTX(ctx context.Context, msg *MQMessage, tx *gorm.DB) error {
	traceID, ok := msg.Header[defaults.TraceIDKey]
	if !ok {
		traceID = trace.FromContext(ctx)
	}
	entry := &common.OutBoxEntry{
		BaseModel: common.BaseModel{ID: msg.ID},
		TraceID:   traceID,
		SendAt:    msg.SendAt,
		Subject:   msg.Subject,
		Header:    msg.Header,
		Payload:   msg.PayLoad,
		Status:    common.STATUS_PENDING,
	}
	if err := query.Use(tx).OutBoxEntry.WithContext(ctx).Create(entry); err != nil {
		return fmt.Errorf("write outbox message %d to %q: %w", msg.ID, msg.Subject, err)
	}
	return nil
}

func (c *RabbitMQClient) closeChannel(ch *amqp.Channel) {
	if err := ch.Close(); err != nil && err != amqp.ErrClosed {
		c.log.Warn("close RabbitMQ channel failed", "error", err)
	}
}

func (c *RabbitMQClient) closeConnection(conn *amqp.Connection) {
	if err := conn.CloseDeadline(time.Now().Add(brokerTimeout)); err != nil && err != amqp.ErrClosed {
		c.log.Warn("close RabbitMQ connection failed", "error", err)
	}
}

func (c *RabbitMQClient) Close() {
	c.mu.Lock()
	c.closed = true
	conn := c.conn
	c.conn = nil
	c.mu.Unlock()
	if conn != nil {
		c.closeConnection(conn)
	}
}
