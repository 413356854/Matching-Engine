-- =============================================================================
-- 异常订单表（QuestDB）
--
-- 写入方：  币币模块（com.me.currency）在自己的下单 producer 异步回调中直接写入；
--           admin 只做后台查询，不参与写入。
-- 数据来源：下单批量消息 me.order.commands-batch 的 Kafka producer 异步回调。
--           投递失败（重试耗尽 / 超过 delivery timeout 等）时，把整批 OrderCommand
--           原样留存；不重发。
-- 为什么不做 DEDUP：
--           回调失败无法判断记录是否已经写入 broker（可能已 append 但 ack 丢失），
--           也不做 orderId / requestId 去重；只要求“留存记录可查”。
--           因此表没有 DEDUP 键，重复回调会产生重复行。
-- 查询：    管理后台 GET /api/v1/admin/abnormal-orders
--
-- 写入方（币币模块）首次写入、admin 首次查询时都会用同一 DDL 自动补建
-- （com.me.shared.order.OrderAbnormalSchema）。本脚本用于手工初始化 / 迁移，
-- 可直接在 QuestDB Web Console 执行。
-- =============================================================================

CREATE TABLE IF NOT EXISTS ord_abnormal (
    order_id LONG,
    request_id STRING,
    user_id SYMBOL INDEX CAPACITY 65536,
    symbol SYMBOL INDEX CAPACITY 1024,
    side SYMBOL,
    type SYMBOL,
    price LONG,
    quantity LONG,
    amount LONG,
    price_scale INT,
    quantity_scale INT,
    quote_scale INT,
    error STRING,
    failed_at TIMESTAMP,
    archived_at TIMESTAMP
) TIMESTAMP(failed_at) PARTITION BY DAY WAL;
