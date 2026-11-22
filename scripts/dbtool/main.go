// Command dbtool 清空测试数据库基线（e2e/排查前归零用）：
// TRUNCATE 全部业务表并清空 RabbitMQ 主队列、重试队列和死信队列。
// 必须先停止测试环境的生产者、Poller 和消费者，避免清理后重新投递未确认的消息。
//
// 用法：
//
//	go run ./scripts/dbtool -config ./config/
package main

import (
	"context"
	"flag"
	"fmt"
	"log"

	"rednote/config"
	"rednote/packages/logger"
	"rednote/packages/mq"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func main() {
	cfgPath := flag.String("config", "./", "path to config file")
	flag.Parse()
	cfg := config.Init(*cfgPath)

	// ---- 主库：TRUNCATE 全部业务表（动态查表，含 auth/outbox/关注等未建模表名）----
	// TODO(阶段3): 迁移 MySQL 后需同步换驱动（gorm.io/driver/mysql）与系统表查询（pg_tables → information_schema.tables）
	db, err := gorm.Open(postgres.Open(cfg.Database.MySQL.URL), &gorm.Config{})
	if err != nil {
		log.Fatalf("连接主库失败: %v", err)
	}
	var tables []string
	if err := db.Raw(`SELECT tablename FROM pg_tables WHERE schemaname='public'`).Scan(&tables).Error; err != nil {
		log.Fatalf("查询表失败: %v", err)
	}
	if len(tables) == 0 {
		log.Println("public 无表，跳过")
	} else {
		trunc := "TRUNCATE TABLE"
		for i, t := range tables {
			if i > 0 {
				trunc += ","
			}
			trunc += " " + t
		}
		trunc += " CASCADE"
		if err := db.Exec(trunc).Error; err != nil {
			log.Fatalf("TRUNCATE 失败: %v", err)
		}
		fmt.Printf("已清空表: %v\n", tables)
	}

	lf, closeLogger := logger.NewLoggerFactory(cfg)
	defer closeLogger()
	client, closeMQ := mq.NewRabbitMQClient(cfg, lf)
	defer closeMQ()
	if err := client.PurgeQueues(context.Background()); err != nil {
		log.Fatalf("清空 RabbitMQ 队列失败: %v", err)
	}
	fmt.Println("已清空 RabbitMQ 队列")
}
