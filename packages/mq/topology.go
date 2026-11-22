package mq

import (
	"context"
	"fmt"
	"rednote/config"
	"rednote/packages/defaults"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const eventsExchange = "rednote.events"

type consumerGroup struct {
	queue   string
	subject string
}

func consumerGroups(cfg config.ConsumerConfig) []consumerGroup {
	return []consumerGroup{
		{cfg.Media.Name, defaults.MediaMessageStream},
		{cfg.Post.Name, defaults.PostMessageStream},
		{cfg.Discover.Index.Name, defaults.PostMessageStream},
		{cfg.Discover.Fanout.Name, defaults.PostMessageStream},
	}
}

func retryQueue(group string, delay time.Duration) string {
	return group + ".retry." + strconv.FormatInt(delay.Milliseconds(), 10)
}

func deadQueue(group string) string { return group + ".dead" }

type brokerQueue struct {
	name string
	args amqp.Table
}

func (c *RabbitMQClient) queues() []brokerQueue {
	var queues []brokerQueue
	for _, g := range c.groups {
		queues = append(queues,
			brokerQueue{g.queue, amqp.Table{"x-queue-type": "quorum", "x-delivery-limit": int32(-1)}},
			brokerQueue{deadQueue(g.queue), amqp.Table{"x-queue-type": "quorum"}},
		)
		for _, delay := range defaults.ConsumerRetryBackOff {
			queues = append(queues, brokerQueue{retryQueue(g.queue, delay), amqp.Table{
				"x-queue-type":              "quorum",
				"x-message-ttl":             delay.Milliseconds(),
				"x-overflow":                "reject-publish",
				"x-dead-letter-exchange":    "",
				"x-dead-letter-routing-key": g.queue,
			}})
		}
	}
	return queues
}

func (c *RabbitMQClient) ensureTopology(conn *amqp.Connection) error {
	queues := c.queues()
	seen := make(map[string]bool, len(queues))
	for _, q := range queues {
		if q.name == "" || len(q.name) > 255 || seen[q.name] {
			return fmt.Errorf("invalid or duplicate RabbitMQ queue name %q", q.name)
		}
		seen[q.name] = true
	}
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer c.closeChannel(ch)
	if err := ch.ExchangeDeclare(eventsExchange, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	for _, q := range queues {
		if _, err := ch.QueueDeclare(q.name, true, false, false, false, q.args); err != nil {
			return fmt.Errorf("declare queue %q: %w", q.name, err)
		}
	}
	// 所有消费组先声明、绑定，再允许发布；延迟重试经默认交换机按队列名归还原组。
	for _, g := range c.groups {
		if err := ch.QueueBind(g.queue, g.subject+".#", eventsExchange, false, nil); err != nil {
			return fmt.Errorf("bind queue %q to %q: %w", g.queue, g.subject, err)
		}
	}
	return nil
}

// QueueStatus 是运维视角的队列状态；Ready 不包含已投递未确认的消息。
type QueueStatus struct {
	Name      string
	Ready     int
	Consumers int
}

// InspectQueues 返回消费、重试、死信队列的就绪消息和消费者数量。
func (c *RabbitMQClient) InspectQueues(ctx context.Context) ([]QueueStatus, error) {
	ch, err := c.openChannel(ctx)
	if err != nil {
		return nil, err
	}
	defer c.closeChannel(ch)
	var stats []QueueStatus
	for _, q := range c.queues() {
		info, err := ch.QueueDeclarePassive(q.name, true, false, false, false, q.args)
		if err != nil {
			return nil, fmt.Errorf("inspect queue %q: %w", q.name, err)
		}
		stats = append(stats, QueueStatus{Name: q.name, Ready: info.Messages, Consumers: info.Consumers})
	}
	return stats, nil
}

// PurgeQueues 清理测试队列；调用前须停止生产者、Poller 与消费者。
func (c *RabbitMQClient) PurgeQueues(ctx context.Context) error {
	ch, err := c.openChannel(ctx)
	if err != nil {
		return err
	}
	defer c.closeChannel(ch)
	// 先清除延迟队列，再清除主队列，避免过期重试消息流入已清空的主队列。
	queues := c.queues()
	for i := len(queues) - 1; i >= 0; i-- {
		if _, err := ch.QueuePurge(queues[i].name, false); err != nil {
			return fmt.Errorf("purge queue %q: %w", queues[i].name, err)
		}
	}
	return nil
}
