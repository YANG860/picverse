<div align="center">

# picverse

**一个以图片为核心的社交分享社区**

记录生活、分享图片、发现同好

[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![React](https://img.shields.io/badge/React-18-61DAFB?logo=react&logoColor=black)](https://react.dev/)
[![ConnectRPC](https://img.shields.io/badge/ConnectRPC-v1-1C2E8A)](https://connectrpc.com/)
[![Vite](https://img.shields.io/badge/Vite-8-646CFF?logo=vite&logoColor=white)](https://vite.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

</div>

---

## 简介

picverse 是一个图片社交平台：用户发布图文笔记、在推荐/热门/关注信息流中浏览内容、通过点赞、收藏、关注、评论与其他用户互动，并借助搜索发现感兴趣的内容。

后端采用 **Go 微服务 + BFF（Backend For Frontend）** 架构，通过 [ConnectRPC](https://connectrpc.com/) 对外提供统一契约；前端为 **React + Vite** 单页应用，媒体文件直传对象存储（预签名 URL），全链路自带草稿、审核与曝光去重等社区能力。

## ✨ 功能特性

- **账户体系**：注册 / 登录（JWT 双令牌 + 无感刷新）/ 登出 / 修改密码 / 编辑资料与头像
- **信息流**：推荐流（曝光去重）/ 热门 / 关注流，游标分页，稳定瀑布流布局
- **内容发布**：多图上传（直传对象存储，预签名 URL）→ 草稿 → 发布 → 审核，带轮询进度
- **互动**：点赞 / 收藏 / 关注 / 多级评论（含楼中楼回复）
- **搜索**：基于 Meilisearch 的笔记全文搜索（综合 / 最新排序）
- **用户主页**：笔记与收藏列表、关注 / 粉丝、他人主页
- **媒体流水线**：上传后自动转码多档变体（216 / 540 / 1080），异步激活

## 🏗 后端架构

### 总览

```
  Web / App
     │  ConnectRPC（protobuf 契约，buf 双端代码生成）
     ▼
  ┌────────────────────────────────────────────────────────────┐
  │  BFF（Backend For Frontend，前端唯一入口）                    │
  │  · 统一鉴权（JWT 校验 / 刷新）· 视图裁剪 · 下游聚合          │
  │  · 统一错误码                                               │
  └───────┬──────────┬──────────┬──────────┬──────────┬────────┘
          ▼          ▼          ▼          ▼          ▼
       auth        user        post       media     discover
     账户/JWT     资料/关系   笔记/互动   媒体资产    信息流/搜索

  异步链路：MySQL 8（业务数据与 Outbox 同事务写入）
              → poller 轮询投递 → RabbitMQ → consumer
              → 图片转码 / 帖子审核 / 索引同步 / 关注流分发
```

浏览器通过 `media` 签发的预签名 URL 直连 MinIO。Redis 用于缓存、热榜和曝光去重，Meilisearch 用于全文搜索；两者均不参与 Outbox 事务。

### 服务职责

| 服务 | 职责 |
| --- | --- |
| **bff** | 前端唯一入口（39 个 RPC）：鉴权、视图聚合、下游编排、限流与错误码统一 |
| **auth** | 注册 / 登录 / 登出 / 刷新令牌 / 改密，JWT 签发与校验 |
| **user** | 用户资料、头像、关注关系与粉丝列表 |
| **post** | 笔记（草稿/发布/审核）、评论、点赞收藏等互动 |
| **media** | 媒体资产生命周期、预签名上传/读取 URL 签发、变体元数据 |
| **discover** | 搜索索引查询（Meilisearch），索引构建入口 |
| **consumer** | 消息消费集群：媒体变体转码、搜索索引同步、关注流扩散、业务流转 |
| **poller** | outbox 兑现器：将事务消息投递到 RabbitMQ |

### 💡 设计亮点

- **BFF 单入口**：前端只面对一份契约（`proto/bff/v1`），下游服务演进不影响客户端；BFF 负责视图裁剪与多服务聚合，客户端不做跨服务拼装
- **事务性 outbox + poller 兑现**：业务事务内写 outbox 表，poller 收到 RabbitMQ 发布确认后标记完成；投递可能重复，消费端幂等
- **两步发布流**：多图直传并轮询媒体状态，全部就绪后调用 `CreateDraft` 保存草稿，再按需调用 `PublishDraft` 提交审核；上传失败可重新提交
- **推荐流曝光去重**：基于 Redis 的曝光集合去重，「短取 ≠ 到底」契约（去重后可能整页为空但游标仍有后续），客户端游标续拉——刷不到重复内容，也不漏内容
- **多档变体转码**：媒体上传后异步审核并转码为 216 / 540 / 1080 三档，正常状态流转为 `UPLOADING → AUDITING → PROCESSING → ACTIVE`，信息流和详情页按场景选择规格，避免拉取原图

- **JWT 双令牌无感刷新**：access 短时效 + refresh 长时效；客户端拦截器捕获过期错误码后**单飞刷新**（并发请求只发一次 Refresh）并原地重放
- **幂等初始化**：索引 settings、消息消费组等在启动时幂等应用（如 `EnsurePostsIndex`），重启/扩容零副作用
- **契约先行**：buf 管理 protobuf，`buf generate` 双端产出（Go 服务端 + TypeScript 客户端），契约变更即编译期发现；配套 connect validate 参数校验中间件

## 🛠 技术栈

| 层 | 技术 |
| --- | --- |
| 后端 | Go 1.26.5 · ConnectRPC（自定义 JWT 拦截器 + ConnectRPC Validate 参数校验） |
| 消息 | RabbitMQ（outbox + poller，消费组独立队列） |
| 存储 | MySQL 8（GORM / gorm/gen）· Redis · MinIO（S3）· Meilisearch |
| 前端 | React 18 · Vite 8 · TypeScript 7 · Tailwind CSS 4 · shadcn/ui · TanStack Query · zustand |
| 契约 | buf（protobuf）→ Go 服务端 + TS 客户端双端代码生成 |
| 部署 | Docker Compose（数据层）· systemd / 进程守护（服务层） |

## 📁 目录结构

```
.
├── cmd/                  # 可执行入口：bff / auth / user / post / media / discover
│                         #           / consumer / poller / gen（代码生成器）
├── internal/             # 各服务业务实现（discover 索引、consumer 消费者等）
├── packages/             # 公共库（auth JWT、oss 对象存储、mq、errmsg、defaults…）
├── proto/                # ConnectRPC 契约（bff/v1 为前端唯一入口契约）
├── gen/                  # Buf 生成的 Go 契约（gen/go）和 gorm/gen 生成的查询（gen/query）
├── web/                  # 前端（React + Vite），web/src/gen 为 TS 契约产物
├── sql/                  # 数据库建表脚本（sql/mysql/，MySQL 8）
├── config/               # 服务配置样例（config.yaml.example，凭据请自行替换）
├── scripts/compose/      # 本地数据层一键起（mysql/rabbitmq/minio/redis/meilisearch）
├── deploy/               # 生产部署编排
├── test/                 # Go 测试
└── doc/                  # 项目文档（general.md 为总览）
```

## 📡 契约与代码生成

- 契约在 `proto/`（`buf.yaml` + `buf.gen.yaml` 管理），**BFF 契约（`proto/bff/v1`）是前端唯一入口**
- `buf generate` 双端产出：Go（`gen/go/`）、TypeScript（`web/src/gen/`，protobuf-es v2 + ConnectRPC Web 客户端）
- 变更契约后请同步 `doc/proto/` 下文档

## 🧪 测试

日常检查（在仓库根目录运行）：

```bash
go test -short ./internal/... ./packages/...  # 跳过依赖 PostgreSQL 模板库的用例，不运行 E2E
(cd web && pnpm lint)                          # 前端 lint（oxlint）
(cd web && pnpm build)                         # TypeScript 类型检查 + Vite 构建
```

- **集成测试**：部分 Go 测试仍通过 [`test/testdb`](test/testdb/) 使用 PostgreSQL 的 `test_template`；当前仓库缺少旧初始化器所需的 `sql/*.sql`，本地 MySQL Compose 不能替代这套测试环境。
- **端到端测试**：`go test ./test/e2e/...` 需要可达的服务及配套数据组件。请指向独立测试环境，运行条件和地址配置见[测试文档](doc/test/test.md#e2e-黑盒端到端测试)。

## 🚢 部署

生产采用 Docker Compose（数据层）+ 进程守护（服务层）+ 隧道网关（入口层）的组合，媒体存储独立成层以隔离图片带宽。完整拓扑、配置与运维踩坑见 [`doc/general.md`](doc/general.md)。

## 📖 文档

| 文档 | 内容 |
| --- | --- |
| [`doc/general.md`](doc/general.md) | 项目总览、部署拓扑、运维坑 |
| [`doc/doc.md`](doc/doc.md) | 文档索引 |
| [`doc/proto/`](doc/proto/) | 契约说明 |
| [`doc/internal/`](doc/internal/) `doc/packages/` | 内部模块说明 |

## 📄 License

[MIT](LICENSE) © picverse contributors
