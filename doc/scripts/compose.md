# rednote 测试容器（Docker Compose）

一条命令拉起 MySQL 8 + RabbitMQ + MinIO 测试环境，含幂等初始化：

| 服务 | 镜像 | 端口 | 初始化 |
| --- | --- | --- | --- |
| `mysql` | mysql:8 | 3306 | 首次启动自动执行 `sql/mysql/*.sql`（挂载到 `/docker-entrypoint-initdb.d`） |
| `rabbitmq` | rabbitmq:4.2-management | AMQP 5672 / 管理界面 15672（本机） | 首次连接由应用声明交换机、队列和绑定 |
| `minio` | minio/minio | 9000 / 9001 | `init-minio` 创建 bucket（默认 `rednote`） |

## 快速开始

```bash
cd scripts/compose
cp .env.example .env   # 填写真实凭据（.env 不入库）
docker compose up -d
docker compose ps      # 等待 mysql/rabbitmq/minio healthy、init-minio exited(0)
```

## 前提

- 目录结构保持仓库布局（`docker-compose.yml` 通过 `../../sql/mysql` 引用建表脚本）：

```
<root>/
├── sql/mysql/            # 建表脚本，随仓库演进
└── scripts/compose/
    ├── docker-compose.yml
    ├── .env.example
    └── .env              # 真实凭据，不入库
```

- 部署到远程服务器时，将 `sql/mysql/` 与 `scripts/compose/` 按上述相对结构同步（如 `/opt/rednote/`）。
  **`sql/mysql/` 变更后须重新同步**（已有数据卷不自动建表，可 `go run ./scripts/mysqlinit` 幂等重放）。

## 凭据

- 全部经 `.env` 注入容器，**禁止提交 `.env`**。
- `config/config.yaml` 中 MySQL、S3 与 `rabbitmq.url` 的凭据须与部署环境一致；测试参数见 [测试文档](../test/test.md)。
- `RABBITMQ_DEFAULT_USER` / `RABBITMQ_DEFAULT_PASS` 用于首次初始化，已有数据卷的用户密码不能只靠修改 `.env` 轮换。

## 常用命令

```bash
docker compose up -d          # 拉起（含一次性 init 服务）
docker compose ps             # 状态（含健康检查）
docker compose logs -f rabbitmq # 跟踪 MQ 日志
docker compose restart mysql # 重启单个服务
docker compose down           # 停止并删除容器（数据卷保留）
docker compose down -v        # 停止并删除数据卷（清空全部数据，慎用）
```

## 幂等性与重建语义

- RabbitMQ 拓扑声明与 `init-minio` 可重复执行；RabbitMQ 队列同名但参数不一致时会报错，不会覆盖。
- `mysql` 的建表脚本仅在数据卷为空时执行一次；schema 变更可 `go run ./scripts/mysqlinit` 幂等重放（或 `down -v` 重建数据卷）。
- 数据卷（如 `mysqldata` / `rabbitmqdata` / `miniodata`）在 `down` 时保留，`down -v` 才会删除。
