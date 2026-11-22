package mq

import (
	"context"
	"fmt"
	"maps"
	"rednote/packages/defaults"
	"slices"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const attemptHeader = "rednote_attempt"

func (c *RabbitMQClient) Subscribe(ctx context.Context, group string, handle func(Delivery) error) (<-chan struct{}, error) {
	if !slices.ContainsFunc(c.groups, func(g consumerGroup) bool { return g.queue == group }) {
		return nil, fmt.Errorf("unknown RabbitMQ consumer group %q", group)
	}
	ch, deliveries, err := c.consume(ctx, group)
	if err != nil {
		return nil, err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if err := c.receive(ctx, group, deliveries, handle); err != nil && ctx.Err() == nil {
				c.log.Warn("RabbitMQ subscription interrupted", "queue", group, "error", err)
			}
			// 未确认的消息随 channel 关闭交回队列，不能因重试/死信发布失败而 ACK。
			c.closeChannel(ch)
			for {
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second):
				}
				ch, deliveries, err = c.consume(ctx, group)
				if err == nil {
					break
				}
				if ctx.Err() == nil {
					c.log.Warn("restore RabbitMQ subscription failed", "queue", group, "error", err)
				}
			}
		}
	}()
	return done, nil
}

func (c *RabbitMQClient) consume(ctx context.Context, group string) (*amqp.Channel, <-chan amqp.Delivery, error) {
	ch, err := c.openChannel(ctx)
	if err != nil {
		return nil, nil, err
	}
	if err := ch.Qos(1, 0, false); err != nil {
		c.closeChannel(ch)
		return nil, nil, err
	}
	deliveries, err := ch.ConsumeWithContext(ctx, group, "", false, false, false, false, nil)
	if err != nil {
		c.closeChannel(ch)
		return nil, nil, err
	}
	return ch, deliveries, nil
}

func (c *RabbitMQClient) receive(ctx context.Context, group string, deliveries <-chan amqp.Delivery, handle func(Delivery) error) error {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return nil
		case d, ok := <-deliveries:
			if !ok {
				return fmt.Errorf("broker closed delivery stream")
			}
			if ctx.Err() != nil {
				return nil
			}
			if err := handle(&rabbitDelivery{Delivery: d, client: c, group: group}); err != nil {
				return fmt.Errorf("settle message %q: %w", d.MessageId, err)
			}
		}
	}
	return nil
}

type rabbitDelivery struct {
	amqp.Delivery
	client *RabbitMQClient
	group  string
}

var _ Delivery = (*rabbitDelivery)(nil)

func (d *rabbitDelivery) Data() []byte { return d.Body }

func (d *rabbitDelivery) Header(key string) string {
	if key == defaults.MessageIDKey && d.MessageId != "" {
		return d.MessageId
	}
	value, _ := d.Headers[key].(string)
	return value
}

func (d *rabbitDelivery) Attempt() uint64 {
	if n, ok := d.Headers[attemptHeader].(int64); ok && n > 0 {
		return uint64(n)
	}
	return 1
}

func (d *rabbitDelivery) Ack() error { return d.Delivery.Ack(false) }

func (d *rabbitDelivery) RetryAfter(ctx context.Context, delay time.Duration) error {
	if !slices.Contains(defaults.ConsumerRetryBackOff, delay) {
		return fmt.Errorf("no retry queue for %s", delay)
	}
	return d.move(ctx, retryQueue(d.group, delay), attemptHeader, int64(d.Attempt()+1))
}

func (d *rabbitDelivery) DeadLetter(ctx context.Context, reason string) error {
	return d.move(ctx, deadQueue(d.group), "rednote_dead_reason", reason)
}

func (d *rabbitDelivery) move(ctx context.Context, queue, key string, value any) error {
	headers := maps.Clone(d.Headers)
	if headers == nil {
		headers = make(amqp.Table)
	}
	// 应用投递序号随重试副本传递，不把 broker 的重投/死信账本复制成应用头部。
	for _, k := range []string{"x-delivery-count", "x-death", "x-first-death-exchange", "x-first-death-queue", "x-first-death-reason", "x-last-death-exchange", "x-last-death-queue", "x-last-death-reason"} {
		delete(headers, k)
	}
	headers[key] = value
	if err := d.client.publish(ctx, "", queue, amqp.Publishing{
		Headers:      headers,
		ContentType:  d.ContentType,
		DeliveryMode: amqp.Persistent,
		MessageId:    d.Header(defaults.MessageIDKey),
		Body:         d.Body,
	}); err != nil {
		return err
	}
	return d.Ack()
}
