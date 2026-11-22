// Command mqprobe 查询 RabbitMQ 主队列、重试队列和死信队列的就绪消息数。
//
// 用法：go run ./scripts/mqprobe -config ./config/
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"rednote/config"
	"rednote/packages/logger"
	"rednote/packages/mq"
)

func main() {
	cfgPath := flag.String("config", "./", "path to config file")
	flag.Parse()
	if err := inspect(config.Init(*cfgPath)); err != nil {
		log.Fatal(err)
	}
}

func inspect(cfg *config.Config) error {
	lf, closeLogger := logger.NewLoggerFactory(cfg)
	defer closeLogger()
	client, closeMQ := mq.NewRabbitMQClient(cfg, lf)
	defer closeMQ()
	queues, err := client.InspectQueues(context.Background())
	if err != nil {
		return fmt.Errorf("检查 RabbitMQ 队列失败: %w", err)
	}
	for _, q := range queues {
		fmt.Printf("queue %s: ready=%d consumers=%d\n", q.Name, q.Ready, q.Consumers)
	}
	return nil
}
