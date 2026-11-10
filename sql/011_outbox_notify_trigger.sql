-- ============================================================
-- outbox 插入通知触发器（LISTEN/NOTIFY 唤醒通路）
-- 设计与排障: doc/internal/poller/poller.md
-- 数据库: PostgreSQL
-- ============================================================

-- -----------------------------------------------------------
-- outbox_notify — out_box_entries 插入时发 pg_notify('outbox')
--   通知在事务提交时才投递（回滚不发），天然对齐 outbox 语义；
--   通知是易失的（断连/无监听即丢），仅作 poller 的"唤醒闹钟"，
--   事实来源仍是 out_box_entries 表，丢通知由 ticker 兜底轮询。
--   同事务内同频道+同负载的重复通知由 PG 自动合并为一条（防风暴）。
-- -----------------------------------------------------------
CREATE OR REPLACE FUNCTION outbox_notify() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('outbox', '');
    RETURN NULL;
END $$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS outbox_insert_notify ON out_box_entries;
CREATE TRIGGER outbox_insert_notify
    AFTER INSERT ON out_box_entries
    FOR EACH ROW EXECUTE FUNCTION outbox_notify();
