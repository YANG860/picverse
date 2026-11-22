# sql/mysql — MySQL 8 建表脚本

生产库（MySQL 8）建表脚本。与 `sql/*.sql`（旧版方言）**逐文件语义等价**，
由旧版 DDL 迁移产生；重构期两套 DDL 并存：

| 目录 | 方言 | 使用方 |
| --- | --- | --- |
| `sql/` | 旧版方言 | 集成测试模板库（`test/testdb` + `scripts/dbinit`，**不动**） |
| `sql/mysql/` | MySQL 8 | 生产/开发库建表（`scripts/mysqlinit`） |

## 应用方式

```bash
# 应用到目标库（幂等，可重复执行）
go run ./scripts/mysqlinit -url "user:pass@tcp(host:3306)/db?charset=utf8mb4&parseTime=true"

# 或以环境变量提供 DSN
MYSQL_URL="user:pass@tcp(host:3306)/db?..." go run ./scripts/mysqlinit
```

也可将本目录挂载到 MySQL 官方镜像的 `/docker-entrypoint-initdb.d/`，首次建库时自动执行
（`scripts/compose` 与 `deploy/tencent2` 均已如此挂载）。

## 幂等性

全部脚本只含 `CREATE TABLE IF NOT EXISTS`（+ 一处 `DROP TABLE IF EXISTS`）：
**索引、唯一约束、CHECK、外键全部内联在 CREATE TABLE 内**——MySQL 8 不支持
`CREATE INDEX IF NOT EXISTS` / `ADD CONSTRAINT IF NOT EXISTS`，内联后靠
`CREATE TABLE IF NOT EXISTS` 整语句幂等。重复执行为 no-op，且不修补已存在的表
（MySQL 侧为新建库，无存量补列场景；旧版的 `ALTER TABLE ... IF NOT EXISTS` 补列/
补约束块因此未移植）。

## 与旧版（sql/）的方言差异（语义不变）

| 项 | 旧版（sql/） | MySQL 8（sql/mysql/） |
| --- | --- | --- |
| JSON 列 | `JSONB` / `JSON` | `JSON` |
| 二进制列 | `BYTEA` | `BLOB` |
| JSON 默认值 | `DEFAULT '{}'` | `DEFAULT (JSON_OBJECT())`（MySQL JSON 列默认值必须是表达式） |
| TEXT 默认值 | `DEFAULT ''` | `DEFAULT ('')`（同上） |
| 部分索引 | `CREATE INDEX ... WHERE status = 0`（002） | 普通复合索引（列序不变） |
| 索引/约束 | 独立 `CREATE INDEX` / `ALTER TABLE ADD CONSTRAINT`（IF NOT EXISTS 幂等） | 内联于 CREATE TABLE |
| 防自关注 CHECK（005） | `CHECK (fan_id <> following_id)` 直接引用列 | 经 VIRTUAL 生成列 `no_self` 中转（MySQL Error 3823：CHECK 不可直接引用带 CASCADE 的外键列，生成列绕开后 CHECK 与 CASCADE 兼得，语义不变） |
| 触发器 | `sql/011`（数据库通知触发器，见下） | **未移植** |
| 批删优化 | `ctid` 子查询批删（009 注释） | `DELETE ... LIMIT` 原生批删（应用层，阶段 3） |

## 已知语义差异（阶段 3 处理，勿踩）

**RowsAffected 计数契约**：业务层大量依赖“UPDATE 匹配行即计 1（值不变也计）”与
“重复插入计 0 行”两套契约（见 `internal/*/v1/*.go` 中 UPDATE 行计数守卫类注释）。
MySQL 一个连接开关无法同时满足两者：

| 场景 | 旧版语义（sql/） | MySQL 默认 | MySQL `clientFoundRows=true` |
| --- | --- | --- | --- |
| UPDATE 匹配但值不变 | 计 1 行 | **计 0 行**（业务误判“不存在”回滚） | 计 1 行 ✓ |
| ON DUPLICATE KEY UPDATE 幂等重复（no-op） | 计 0 行 | 计 0 行 ✓ | **计 1 行**（幂等检测失效） |

推荐解法（阶段 3 验证后落地）：DSN 加 `clientFoundRows=true` 保 UPDATE 契约，
幂等登记类插入从 `clause.OnConflict{DoNothing: true}` 改为 `INSERT IGNORE`
（重复行不受 found-rows 开关影响，恒计 0 行，需实测确认）。

## 排序规则（语义决策，默认行为对齐旧版）

- 表默认 `utf8mb4_0900_ai_ci`（MySQL 8 默认）。
- `user_credentials.email` 显式 `COLLATE utf8mb4_bin`：邮箱唯一约束与登录查找
  保持旧版的**大小写敏感**语义（`A@x.com` 与 `a@x.com` 是两个账号）。
  若产品要求登录不区分大小写，删除该列的 COLLATE 子句并清理大小写重复数据即可。

## 011（插入通知触发器）为何不在本目录

旧版 `sql/011_outbox_notify_trigger.sql` 在 outbox 插入时发数据库通知给 poller“叫醒”。
MySQL 无对应机制；已确定方案：**poller 仅以 ticker 轮询**（outbox 表是事实来源，无唤醒通路），
消息投递时延为 `poller.interval` 量级。
