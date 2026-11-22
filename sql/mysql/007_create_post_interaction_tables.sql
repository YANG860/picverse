-- ============================================================
-- post 互动相关表（点赞 / 收藏明细）（MySQL 8）
-- 与 sql/007_create_post_interaction_tables.sql（PostgreSQL，集成测试用）语义等价
-- 生成自 GORM 模型定义（internal/post/models/models.go）
-- 数据库: MySQL 8
--
-- 口径（doc/design/interaction.md）：
--   - like_count / favourite_count 以明细为准，posts 统计列同事务条件更新（强一致）
--   - 浏览计数无明细表（PV 近似，异步消息累加 posts.view_count），故本文件不含 post_views
--   - 明细表唯一约束 (post_id, user_id) + OnConflict Do Nothing 天然幂等
--     （MySQL 侧 GORM 将其翻译为 ON DUPLICATE KEY UPDATE，见验证清单）
--   - 删帖物理回收（consumer handleDeletePost）连带物理删除该帖全部点赞/收藏明细，
--     否则残留行会被「我点赞/收藏的帖子」查询命中并指向不存在的帖子
--
-- 与 PG 版差异（方言转换，语义不变）：
--   - PG 版的 ALTER TABLE ... ADD CONSTRAINT UNIQUE 补建块 → 内联 UNIQUE KEY
--     （MySQL 8 无 ADD CONSTRAINT IF NOT EXISTS，内联 + CREATE TABLE IF NOT EXISTS 幂等）
--   - 索引内联于 CREATE TABLE
-- ============================================================

-- -----------------------------------------------------------
-- 1. post_likes — 帖子点赞明细
--    一行 = 一个用户对一个帖子的点赞（明细为准，like_count = 行数）
-- -----------------------------------------------------------
CREATE TABLE IF NOT EXISTS post_likes (
    id         BIGINT NOT NULL PRIMARY KEY,                          -- 雪花ID
    created_at BIGINT NOT NULL DEFAULT 0,                            -- 创建时间(unix毫秒)
    updated_at BIGINT NOT NULL DEFAULT 0,                            -- 更新时间(unix毫秒)

    post_id    BIGINT NOT NULL DEFAULT 0,                            -- 帖子ID(雪花ID)
    user_id    BIGINT NOT NULL DEFAULT 0,                            -- 点赞者ID(雪花ID)

    -- 防重复点赞（OnConflict Do Nothing 幂等锚点）：一行 = 一赞，行数即 like_count
    UNIQUE KEY uk_post_likes_post_user (post_id, user_id),

    -- 索引 1: 用户点赞列表（v2 "我赞过的帖子" 预留，本版本无消费查询）
    -- 对应（v2）repo.GetLikedPostIDs()
    --   WHERE user_id = ? ORDER BY created_at DESC, id DESC LIMIT ?
    -- 唯一约束 uk_post_likes_post_user 最左列为 post_id，服务不了按 user 的反查，需独立索引
    KEY idx_post_likes_user (user_id, created_at DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- -----------------------------------------------------------
-- 2. post_favourites — 帖子收藏明细
--    与 post_likes 同构（明细为准，favourite_count = 行数）
-- -----------------------------------------------------------
CREATE TABLE IF NOT EXISTS post_favourites (
    id         BIGINT NOT NULL PRIMARY KEY,                          -- 雪花ID
    created_at BIGINT NOT NULL DEFAULT 0,                            -- 创建时间(unix毫秒)
    updated_at BIGINT NOT NULL DEFAULT 0,                            -- 更新时间(unix毫秒)

    post_id    BIGINT NOT NULL DEFAULT 0,                            -- 帖子ID(雪花ID)
    user_id    BIGINT NOT NULL DEFAULT 0,                            -- 收藏者ID(雪花ID)

    -- 防重复收藏（OnConflict Do Nothing 幂等锚点）
    UNIQUE KEY uk_post_favourites_post_user (post_id, user_id),

    -- 索引 2: 用户收藏列表（v2 "我收藏的帖子" 预留，本版本无消费查询）
    -- 对应（v2）repo.GetFavouritedPostIDs()
    --   WHERE user_id = ? ORDER BY created_at DESC, id DESC LIMIT ?
    KEY idx_post_favourites_user (user_id, created_at DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
