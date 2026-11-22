-- ============================================================
-- auth 相关表（MySQL 8）
-- 与 sql/003_create_auth_tables.sql（PostgreSQL，集成测试用）语义等价
-- 数据库: MySQL 8
--
-- 与 PG 版差异（方言转换）：
--   - 唯一索引内联于 CREATE TABLE（MySQL 8 无 CREATE INDEX IF NOT EXISTS）
--   - email 列显式 COLLATE utf8mb4_bin：保持 PG 的大小写敏感语义
--     （邮箱唯一约束与登录查找 WHERE email = ? 均区分大小写）。
--     表默认排序规则为 utf8mb4_0900_ai_ci（不区分大小写），如产品要求
--     登录不区分邮箱大小写，去掉本行 COLLATE 即可（需同步清理大小写重复数据）
-- ============================================================

-- -----------------------------------------------------------
-- 1. user_credentials — 用户凭证表
--    存储用户注册信息、密码哈希、角色、刷新令牌ID等
-- -----------------------------------------------------------
CREATE TABLE IF NOT EXISTS user_credentials (
    id                   BIGINT       NOT NULL PRIMARY KEY,              -- 雪花ID
    created_at           BIGINT       NOT NULL DEFAULT 0,                -- 创建时间(unix毫秒)
    updated_at           BIGINT       NOT NULL DEFAULT 0,                -- 更新时间(unix毫秒)

    email                VARCHAR(255) COLLATE utf8mb4_bin NOT NULL,      -- 邮箱地址（utf8mb4_bin：大小写敏感，对齐 PG 语义）
    password_hash        VARCHAR(255) NOT NULL,                          -- 密码哈希
    role                 INTEGER      NOT NULL DEFAULT 0,                -- 角色(枚举)

    refresh_token_id_web    VARCHAR(255) NOT NULL DEFAULT '',            -- Web端刷新令牌ID
    refresh_token_id_mobile VARCHAR(255) NOT NULL DEFAULT '',            -- Mobile端刷新令牌ID

    -- 唯一索引：邮箱（大小写敏感，与 email 列排序规则一致）
    UNIQUE KEY idx_user_credentials_email (email)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
