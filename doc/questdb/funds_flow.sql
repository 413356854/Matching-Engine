-- =============================================================================
-- 资金流水表（QuestDB）
--
-- 数据来源：Kafka topic me.funds-batch（key=symbol），admin 模块消费后通过
--           QWP/JDBC 批量写入。
-- 写入范围：账户模块每条充值 / 扣账 / 冻结 / 结算腿产生一条 FundsFlowEvent。
-- event_id：账户序列对象 AccountSeqWatermarks#nextFlowId() 分配的全局流水号（LONG），
--           不再使用 requestId 拼接字符串。
-- 幂等：    funds_flow 无 DEDUP；Kafka 事务回滚重投可能重复写入已写入的前缀行。
--
-- 从旧版本升级：旧表 event_id 为 STRING，与 LONG 不兼容，需在停应用后迁移：
--     TRUNCATE TABLE funds_flow;                               -- 旧流水不再需要时
--     ALTER TABLE funds_flow ALTER COLUMN event_id TYPE LONG;  -- 保留旧行时非数字 id 变 NULL
--
-- 应用启动后首次访问仓库时也会用同一 DDL 自动补建（QuestDbSchema）。本脚本用于
-- 手工初始化 / 迁移，可直接在 QuestDB Web Console 执行。
-- =============================================================================

CREATE TABLE IF NOT EXISTS funds_flow (
    event_id LONG,
    request_id STRING,
    user_id SYMBOL INDEX CAPACITY 65536,
    currency SYMBOL INDEX CAPACITY 1024,
    log_type SYMBOL INDEX CAPACITY 1024,
    op SYMBOL,
    log_desc STRING,
    amount LONG,
    available_before LONG,
    available_after LONG,
    frozen_before LONG,
    frozen_after LONG,
    seq LONG,
    occurred_at TIMESTAMP,
    archived_at TIMESTAMP
) TIMESTAMP(occurred_at) PARTITION BY DAY WAL;
