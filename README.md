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
  │  · 双层限流（全局 + 每 IP）· 统一错误码                      │
  └───────┬──────────┬──────────┬──────────┬──────────┬────────┘
          ▼          ▼          ▼          ▼          ▼
       auth        user        post       media     discover
     账户/JWT     资料/关系   笔记/评论   媒体资产    搜索索引
                 │          /互动       /预签名     查询
                 │             │           │
                 │             │           ├─► 对象存储（预签名直传/直出）
                 │             │           │
                 └──────┬──────┴─────┬─────┘
                        ▼            ▼
              PostgreSQL · Redis · Meilisearch
                        │
                        ▼  （事务性 outbox + poller 兑现）
                   NATS JetStream
                        │
                        ▼
        consumer 集群：变体转码 / 索引同步 / 关注流扩散 / 消息流转
```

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
| **poller** | outbox 兑现器：把事务消息可靠送入 JetStream |

### 💡 设计亮点

- **BFF 单入口**：前端只面对一份契约（`proto/bff/v1`），下游服务演进不影响客户端；BFF 负责视图裁剪与多服务聚合，客户端不做跨服务拼装
- **事务性 outbox + poller 兑现**：业务库事务内写 outbox 表，poller 定时兑现进 JetStream——**消息不丢、不重（幂等消费）**，业务一致性与消息可靠性解耦
- **媒体直传直出**：上传/下载均走对象存储预签名 URL，二进制不过应用层，带宽与并发压力外置；URL 按场景签发（多档变体），支持过期与防盗链
- **两步发布流**：`UploadMedia`（直传+轮询激活）→ `CreateDraft` → `PublishDraft`，上传失败/审核中/草稿态全程可恢复，天然支撑多图与断点体验
- **推荐流曝光去重**：基于 Redis 的曝光集合去重，「短取 ≠ 到底」契约（去重后可能整页为空但游标仍有后续），客户端游标续拉——刷不到重复内容，也不漏内容
- **多档变体转码**：上传即触发异步转码（216/540/1080 三档），状态机驱动激活（PENDING → ACTIVE），信息流/详情页按场景取用，避免拉取原图
- **舱壁式限流**：每下游服务在途请求并发上限（`max_inflight × timeout` 即堆积上界，满舱快速失败）+ 全局/每 IP 双层限流（令牌桶），故障隔离与自我保护兼顾
- **JWT 双令牌无感刷新**：access 短时效 + refresh 长时效；客户端拦截器捕获过期错误码后**单飞刷新**（并发请求只发一次 Refresh）并原地重放
- **幂等初始化**：索引 settings、消息消费组等在启动时幂等应用（如 `EnsurePostsIndex`），重启/扩容零副作用
- **契约先行**：buf 管理 protobuf，`buf generate` 双端产出（Go 服务端 + TypeScript 客户端），契约变更即编译期发现；配套 connect validate 参数校验中间件

## 🛠 技术栈

| 层 | 技术 |
| --- | --- |
| 后端 | Go 1.26 · ConnectRPC · connect-middleware（JWT 鉴权/校验） |
| 消息 | NATS JetStream（outbox + poller 事务兑现） |
| 存储 | PostgreSQL · Redis · MinIO（S3）· Meilisearch |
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
├── gen/                  # buf 生成的 Go 代码
├── web/                  # 前端（React + Vite），web/src/gen 为 TS 契约产物
├── sql/                  # 数据库初始化脚本（compose initdb 自动挂载）
├── config/               # 服务配置样例（config.yaml.example，凭据请自行替换）
├── scripts/compose/      # 本地数据层一键起（pg/nats/minio/redis/meilisearch）
├── deploy/               # 生产部署编排
├── test/                 # Go 测试
└── doc/                  # 项目文档（general.md 为总览）
```

## 🚀 快速开始

### 前置

- Go ≥ 1.26、Node ≥ 20、pnpm 10、Docker + Docker Compose
- buf（生成契约代码）

### 1. 启动数据层

```bash
cd scripts/compose
cp .env.example .env   # 按需修改凭据
docker compose up -d   # pg / nats / minio / redis / meilisearch + 两个 init 容器
```

### 2. 生成契约代码

```bash
buf generate   # 产出 gen/（Go）与 web/src/gen/（TS）
```

### 3. 配置并启动服务

```bash
cp config/config.yaml.example config/config.yaml   # 填入你的数据层地址与凭据
./build.sh                                          # 编译全部服务到 tmp/
# 依次启动（生产用 systemd/nohup，本地直接跑二进制）：
tmp/auth/auth       -config ./config/
tmp/user/user       -config ./config/
tmp/post/post       -config ./config/
tmp/media/media     -config ./config/
tmp/discover/discover -config ./config/
tmp/consumer/consumer -config ./config/   # NATS 消费者（转码/索引/扩散）
tmp/poller/poller   -config ./config/     # outbox 兑现器
tmp/bff/bff         -config ./config/     # 前端唯一入口
```

> ⚠️ consumer 需在 NATS stream 就绪后启动，否则 durable 订阅会静默创建失败（详见 `doc/general.md` 运维坑）。

### 4. 启动前端

```bash
cd web
pnpm install
pnpm dev        # 本地开发默认地址（Vite 会打印），/bff.v1.BFFService 反代到本机 BFF
```

开发期另有 `/mock/*` 路由展示纯 UI（不调 API），用于视觉验证。

## 📡 契约与代码生成

- 契约在 `proto/`（`buf.yaml` + `buf.gen.yaml` 管理），**BFF 契约（`proto/bff/v1`）是前端唯一入口**
- `buf generate` 双端产出：Go（`gen/`）、TypeScript（`web/src/gen/`，protobuf-es v2 + ConnectRPC Web 客户端）
- 变更契约后请同步 `doc/proto/` 下文档

## 🧪 测试

```bash
go test ./...        # Go 单测/集成测试
cd web && pnpm lint  # 前端 lint（oxlint）；tsc --noEmit 亦可
```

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
