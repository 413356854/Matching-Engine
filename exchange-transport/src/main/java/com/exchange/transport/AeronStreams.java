package com.exchange.transport;

import com.exchange.common.routing.SlotRouter;

/**
 * Aeron channel/stream-id registry.
 *
 * <p>并行下单链路按 Slot 划分 Stream，全部是单向消息队列：</p>
 * <pre>
 *   Order   Submit WAL    3000（Gateway 新单/撤单）
 *   Order   Freeze-Ack WAL 3001（Account 冻结回执）
 *   Account Freeze WAL    3100（Order 新单冻结）
 *   Account Settle WAL    3101（Order 解冻/结算合批 + Admin 充值）
 *   Order   Slot i：insert 入口队列 1000+i、update 入口队列 1200+i，结果流 1100+i
 *   Order   Slot i：委托历史流 1300+i、成交流 1400+i；行情队列（单条）1700、盘口快照队列（单条）1800
 *   委托通知队列（单条）1950（Order update 线程 → websocket，best-effort）
 *   Account Slot i：命令队列 2000+i（由 WAL 模块分发），admin 充值应答 2100+i
 *   Account 资金流水流（单条）1600
 * </pre>
 *
 * <p>具体分配由 {@link SlotStreamTopology} 统一计算（可配置）。本类只保留常用常量，
 * 避免业务代码里散落数字。</p>
 */
public final class AeronStreams {

    public static final String IPC = "aeron:ipc";

    /** Order insert 入口队列起始 ID（Order Slot i → 1000 + i，只承载 newOrder）。 */
    public static final int ORDER_INSERT_STREAM_BASE =
            SlotStreamTopology.DEFAULT_ORDER_INSERT_STREAM_BASE;
    /** Order update 入口队列起始 ID（Order Slot i → 1200 + i，承载 freezeAck / cancelOrder）。 */
    public static final int ORDER_UPDATE_STREAM_BASE =
            SlotStreamTopology.DEFAULT_ORDER_UPDATE_STREAM_BASE;
    /** Order Slot 结果流起始 ID（Order Slot i → 1100 + i）。 */
    public static final int ORDER_REPLY_STREAM_BASE =
            SlotStreamTopology.DEFAULT_ORDER_REPLY_STREAM_BASE;
    /** Account Slot 命令队列起始 ID（Account Slot i → 2000 + i）。 */
    public static final int ACCOUNT_REQUEST_STREAM_BASE =
            SlotStreamTopology.DEFAULT_ACCOUNT_REQUEST_STREAM_BASE;
    /** Account Slot admin 应答流起始 ID（Account Slot i → 2100 + i）。 */
    public static final int ACCOUNT_REPLY_STREAM_BASE =
            SlotStreamTopology.DEFAULT_ACCOUNT_REPLY_STREAM_BASE;
    /** Order Submit WAL 入口队列（Gateway 新单/撤单 → WAL 模块）。 */
    public static final int ORDER_SUBMIT_WAL_STREAM =
            SlotStreamTopology.DEFAULT_ORDER_SUBMIT_WAL_STREAM;
    /** Order Freeze-Ack WAL 入口队列（Account 冻结回执 → WAL 模块）。 */
    public static final int ORDER_FREEZE_ACK_WAL_STREAM =
            SlotStreamTopology.DEFAULT_ORDER_FREEZE_ACK_WAL_STREAM;
    /** Account Freeze WAL 入口队列（Order 新单冻结命令 → WAL 模块）。 */
    public static final int ACCOUNT_FREEZE_WAL_STREAM =
            SlotStreamTopology.DEFAULT_ACCOUNT_FREEZE_WAL_STREAM;
    /** Account Settle WAL 入口队列（Order 解冻/结算合批 + Admin 充值 → WAL 模块）。 */
    public static final int ACCOUNT_SETTLE_WAL_STREAM =
            SlotStreamTopology.DEFAULT_ACCOUNT_SETTLE_WAL_STREAM;
    /** Account 资金流水流（Account Slot → history 模块，写 mf_funds_flow）。 */
    public static final int ACCOUNT_FUNDS_STREAM =
            SlotStreamTopology.DEFAULT_ACCOUNT_FUNDS_STREAM;
    /** 行情队列（Order update 线程 → marketdata 模块，聚合行情）。 */
    public static final int MARKET_DATA_STREAM =
            SlotStreamTopology.DEFAULT_MARKET_DATA_STREAM;
    /** 盘口快照队列（Order update 线程 → websocket 模块，前 N 档盘口）。 */
    public static final int ORDER_BOOK_STREAM =
            SlotStreamTopology.DEFAULT_ORDER_BOOK_STREAM;
    /** 委托通知队列（Order update 线程 → websocket 模块，best-effort 实时委托状态通知）。 */
    public static final int ORDER_NOTIFY_STREAM =
            SlotStreamTopology.DEFAULT_ORDER_NOTIFY_STREAM;

    /** 并行链路默认 Order Slot 数。 */
    public static final int DEFAULT_ORDER_SLOT_COUNT = SlotRouter.DEFAULT_ORDER_SLOT_COUNT;
    /** 并行链路默认 Account Slot 数。 */
    public static final int DEFAULT_ACCOUNT_SLOT_COUNT = SlotRouter.DEFAULT_ACCOUNT_SLOT_COUNT;

    private AeronStreams() {
    }

    /** Order Slot insert 入口队列：{@code 1000 + slot}。 */
    public static int orderInsertStream(int slot) {
        return ORDER_INSERT_STREAM_BASE + slot;
    }

    /** Order Slot update 入口队列：{@code 1200 + slot}。 */
    public static int orderUpdateStream(int slot) {
        return ORDER_UPDATE_STREAM_BASE + slot;
    }

    /** Order Slot 结果流：{@code 1100 + slot}。 */
    public static int orderReplyStream(int slot) {
        return ORDER_REPLY_STREAM_BASE + slot;
    }

    /** Account Slot 命令队列：{@code 2000 + slot}。 */
    public static int accountRequestStream(int slot) {
        return ACCOUNT_REQUEST_STREAM_BASE + slot;
    }

    /** Account Slot admin 应答流：{@code 2100 + slot}。 */
    public static int accountReplyStream(int slot) {
        return ACCOUNT_REPLY_STREAM_BASE + slot;
    }
}
