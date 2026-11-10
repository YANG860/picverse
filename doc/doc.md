# rednote 文档索引

rednote 是一个仿小红书的图片社交论坛后端，基于 Go + ConnectRPC + NATS JetStream + GORM/PostgreSQL + MinIO 构建。

本目录采用与代码镜像的结构组织文档。阅读顺序建议：`general.md`（全局约定与架构）→ 各模块文档。

## 文档规范（全局规定）

1. **只描述现状**：文档只描述、解释说明当下**已实现**的功能与使用方法，定位是辅助理解代码。
2. **不做设计规划**：不写未实现的设计、路线图、里程碑等任何规划性内容。
3. **不描述不存在的功能**：没有的功能不得出现在文档中（含“待实现 / 规划中 / TODO”类描述）。
4. **以代码为准**：文档与代码实现冲突时，一律以具体代码实现为准；发现不符应修正文档。
5. **同步更新**：功能增删改时同步更新对应文档，不滞后、不超前。

## 目录

### 顶层
| 文档 | 说明 |
| --- | --- |
| [general.md](general.md) | 全局约定、技术栈、架构总览、目录结构 |
| [log.md](log.md) | 日志体系（logger 包、trace 关联、分级与记录约定、目标可观测栈） |
| [proto/proto.md](proto/proto.md) | proto 消息与错误返回规范（Result / fail / err 约定） |
| [config/config.md](config/config.md) | 配置项参考（config.yaml） |

### internal — 业务模块
| 文档 | 说明 |
| --- | --- |
| [internal/auth/auth.md](internal/auth/auth.md) | 认证服务：注册 / 登录 / Token 换发 / 登出 |
| [internal/user/user.md](internal/user/user.md) | 用户服务：资料增改（含独立头像更新）、关注关系、封禁 |
| [internal/media/media.md](internal/media/media.md) | 媒体服务：上传、异步处理流水线、引用计数、清理 |
| [internal/common/common.md](internal/common/common.md) | 公共模型与 Outbox（事务性发件箱） |
| [internal/consumer/consumer.md](internal/consumer/consumer.md) | 消息消费者：MessageLoop 基座 + 媒体处理状态机 / 帖子状态机 / 索引同步 / 关注流扇出 |
| [internal/discover/discover.md](internal/discover/discover.md) | 搜推服务：关注流（推拉归并）、搜索（Meilisearch）、推拉分流与发件箱缓存 |
| [internal/poller/poller.md](internal/poller/poller.md) | Outbox Poller：轮询发件箱投递到 JetStream；收件箱保留期清理 |

### packages — 基础组件
| 文档 | 说明 |
| --- | --- |
| [packages/db/db.md](packages/db/db.md) | GORM 连接（PG / SQLite）、日志适配、语义化错误 |
| [packages/rpc/rpc.md](packages/rpc/rpc.md) | 下游 connectrpc 客户端、服务发现传输层（负载均衡 / 故障转移） |
| [packages/mq/mq.md](packages/mq/mq.md) | NATS JetStream 客户端、事务性消息（Send / SendTX） |
| [packages/oss/oss.md](packages/oss/oss.md) | S3 / MinIO 对象存储封装、预签名 URL |
| [packages/jwt/jwt.md](packages/jwt/jwt.md) | JWT 签发 / 校验、Claims、ConnectRPC 拦截器 |
| [packages/trace/trace.md](packages/trace/trace.md) | 链路追踪（trace_id 透传）与拦截器 |
| [packages/logger/logger.md](packages/logger/logger.md) | slog 日志工厂、缓冲/轮转输出、trace 关联 |
| [packages/utils/utils.md](packages/utils/utils.md) | 工具集：雪花 ID、S3 key、协程池、JSON 解析、格式校验 |
| [packages/defaults/defaults.md](packages/defaults/defaults.md) | 全局默认常量 |
| [packages/errmsg/err.md](packages/errmsg/err.md) | 可枚举业务错误码 |
| [packages/cache/cache.md](packages/cache/cache.md) | 缓存层（Cache-Aside）：通用原语 + 帖子/用户实体缓存 + 浏览计数器 |
| [packages/redis/redis.md](packages/redis/redis.md) | Redis 客户端（连接工厂） |
| [packages/meili/meili.md](packages/meili/meili.md) | Meilisearch 客户端：索引同步封装（EnsureIndex / Upsert / Delete，任务阻塞至生效） |
| [packages/cms/cms.md](packages/cms/cms.md) | 腾讯云内容安全（CMS）客户端：文本 TMS + 图片 IMS 审核（Block/Review/Pass 裁决、服务不可用/内容不可审错误分离） |

### test — 测试
| 文档 | 说明 |
| --- | --- |
| [test/test.md](test/test.md) | 测试体系总览（模板库克隆、单元/集成、E2E） |
| [test/testdb.md](test/testdb.md) | 模板库克隆独立测试库（templateDB 方案） |
| [test/testsnowflake.md](test/testsnowflake.md) | 测试用雪花节点初始化 |
| [test/testoss.md](test/testoss.md) | `oss.S3Repo` 本地内存模拟 |
| [test/testmq.md](test/testmq.md) | `mq.MQClient` 本地内存模拟 |

## 模块完成度

文档聚焦于**已实现/可用**的模块：

- **redis**：仅封装了客户端与健康检查。
