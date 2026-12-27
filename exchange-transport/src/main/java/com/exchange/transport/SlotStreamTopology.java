package com.exchange.transport;

import com.exchange.common.routing.SlotRouter;
import java.util.Arrays;

/**
 * 并行下单链路的 Aeron Stream 拓扑（默认 2 Order Slot + 2 Account Slot + 4 条 WAL 入口队列）。
 *
 * <p>下单链路全部走单向消息队列：</p>
 * <ul>
 *   <li><b>Order Submit WAL 队列</b>（{@code orderSubmitWalStream}）：Gateway 写新单/撤单；
 *       消费方是 WAL 模块，落盘后按消息类型与 {@code slot(pairId)} 分发；</li>
 *   <li><b>Order Freeze-Ack WAL 队列</b>（{@code orderFreezeAckWalStream}）：Account 写冻结回执；
 *       消费方是 WAL 模块，优先消费后按 {@code slot(pairId)} 分发到 update 队列；</li>
 *   <li><b>每个 Order Slot 两条独立入口队列</b>：
 *       insert 队列（{@code orderInsertStreamBase + slot}）只承载 {@code newOrder}，
 *       update 队列（{@code orderUpdateStreamBase + slot}）承载 {@code freezeAck} 与
 *       {@code cancelOrder}；分别由该 Slot 的 insert/update 固定线程消费；</li>
 *   <li><b>Account Freeze WAL 队列</b>（{@code accountFreezeWalStream}）：Order 以
 *       {@code AccountCommandBatchCodec} 批次写新单冻结命令（仅 FREEZE）；消费方是 WAL 模块，按批次接收并逐条
 *       落盘，再按 {@code slot(userId)} 分发到对应 Account Slot 命令队列；</li>
 *   <li><b>Account Settle WAL 队列</b>（{@code accountSettleWalStream}）：Order 以
 *       {@code AccountCommandBatchCodec} 批次写解冻 Release 与成交结算 SettleFill（合批）、Admin 以单条命令批次写充值；消费方是
 *       WAL 模块，优先消费后按 {@code slot(userId)} 分发到对应 Account Slot 命令队列；</li>
 *   <li><b>Order Settle Ack 控制队列</b>（{@code orderSettleAckStream}，单条，默认 3102）：
 *       Order Slot update 线程在处理完 update 批次后，把本批实际出现的
 *       {@code CANCEL}/{@code FREEZE_ACK} 及其批次序列号通过
 *       {@code SettleAckBatchRecordCodec} 发给 WAL 模块；只更新 consumed 进度，
 *       不写 WAL、不路由下游；</li>
 *   <li>每个 Order Slot 独占一条结果流（{@code orderReplyStreamBase + slot}）：
 *       两条执行线程把终态结果按 correlationId 发回 Gateway；</li>
 *   <li>每个 Order Slot 独占一条委托终态历史流（{@code orderHistoryStreamBase + slot}）：
 *       insert/update 两条执行线程把本批完结的委托以 {@code OrderHistoryBatchCodec} 批次发往
 *       history 模块，由 history 模块写 QuestDB 的 {@code order_history}；</li>
 *   <li>每个 Order Slot 独占一条撮合成交流（{@code orderTradeStreamBase + slot}）：
 *       update 线程把本批成交以 {@code TradeHistoryBatchCodec} 批次发往 history 模块，
 *       由 history 模块写入 QuestDB 的 {@code mf_trade}；</li>
 *   <li>每个 Account Slot 独占一条命令队列（{@code accountRequestStreamBase + slot}）：
 *       由 WAL 模块写入，冻结/解冻/结算/充值命令只有该 Slot 的 Account Worker 线程 poll；</li>
 *   <li>每个 Account Slot 独占一条 admin 应答流（{@code accountReplyStreamBase + slot}）：
 *       充值回执。</li>
 *   <li>Account 资金流水流（{@code accountFundsStream}，单条）：各 Account Slot 把本批资金流水
 *       以 {@code FundsFlowBatchCodec} 批次发往 history 模块，由 history 模块写入 QuestDB
 *       的 {@code mf_funds_flow}；</li>
 *   <li>行情队列（{@code marketDataStream}，单条）：Order update 线程把 freezeAck 撮合批次
 *       产生的成交记录集聚合为行情（{@code MarketDataTickCodec}），发往行情模块消费；</li>
 *   <li>盘口快照队列（{@code orderBookStream}，单条）：Order update 线程在批次撮合结束后
 *       读取每个变化交易对的前 N 档盘口（{@code OrderBookSnapshotCodec}），发往 websocket 模块消费；</li>
 *   <li>最新 K 线队列（{@code klineStream}，单条）：marketdata 模块把内存中发生变化的当前
 *       K 线快照（{@code KlineSnapshotCodec}）发往 websocket 模块，随盘口帧实时推送；</li>
 *   <li>委托通知队列（{@code orderNotifyStream}，单条）：Order update 线程把本批 freezeAck
 *       下单成功/失败与撮合后的委托状态结果集（{@code OrderNotificationBatchCodec}）以
 *       best-effort 方式发往 websocket 模块，无订阅者/背压直接丢弃，不阻塞撮合主线程；</li>
 * </ul>
 *
 * <p>默认布局：</p>
 * <pre>
 *   Order   Submit WAL = 3000       Order   Freeze-Ack WAL = 3001
 *   Account Freeze WAL = 3100       Account Settle WAL = 3101
 *   Order Settle Ack control = 3102 (Order update → WAL, consumed only)
 *   Order   insert Slot i = 1000 + i (1000~1001)   Order   update Slot i = 1200 + i (1200~1201)
 *   Order   Slot i 结果流 = 1100 + i (1100~1101)
 *   Order   Slot i 委托历史流 = 1300 + i (1300~1301)
 *   Order   Slot i 成交流 = 1400 + i (1400~1401)
 *   Account 资金流水流 = 1600       行情队列 = 1700       盘口快照队列 = 1800       最新 K 线队列 = 1900
 *   委托通知队列 = 1950
 *   Account Slot i 命令队列 = 2000 + i (2000~2001)   Account Slot i admin 应答 = 2100 + i (2100~2101)
 * </pre>
 *
 * <p>构造时校验：Slot 数在 {@code [1, 1024]}，所有 Stream 区间互不重叠，避免消息
 * 串台。</p>
 */
public record SlotStreamTopology(
        int orderSlotCount,
        int orderInsertStreamBase,
        int orderUpdateStreamBase,
        int orderReplyStreamBase,
        int orderHistoryStreamBase,
        int orderTradeStreamBase,
        int accountSlotCount,
        int accountRequestStreamBase,
        int accountReplyStreamBase,
        int orderSubmitWalStream,
        int orderFreezeAckWalStream,
        int accountFreezeWalStream,
        int accountSettleWalStream,
        int accountFundsStream,
        int marketDataStream,
        int orderBookStream,
        int klineStream,
        int orderSettleAckStream,
        int orderNotifyStream) {

    /** 默认 Order Slot 数。 */
    public static final int DEFAULT_ORDER_SLOT_COUNT = SlotRouter.DEFAULT_ORDER_SLOT_COUNT;
    /** 默认 Account Slot 数。 */
    public static final int DEFAULT_ACCOUNT_SLOT_COUNT = SlotRouter.DEFAULT_ACCOUNT_SLOT_COUNT;

    /** Order insert 入口队列起始 Stream ID（1000~1001）。 */
    public static final int DEFAULT_ORDER_INSERT_STREAM_BASE = 1_000;
    /** Order update 入口队列起始 Stream ID（1200~1201）。 */
    public static final int DEFAULT_ORDER_UPDATE_STREAM_BASE = 1_200;
    /** Order 结果流起始 Stream ID（1100~1101）。 */
    public static final int DEFAULT_ORDER_REPLY_STREAM_BASE = 1_100;
    /** Order 委托终态历史流起始 Stream ID（1300~1301）。 */
    public static final int DEFAULT_ORDER_HISTORY_STREAM_BASE = 1_300;
    /** Order 撮合成交流起始 Stream ID（1400~1401）。 */
    public static final int DEFAULT_ORDER_TRADE_STREAM_BASE = 1_400;
    /** Account 资金流水历史流 Stream ID（单条，Account Slot → history 模块写 mf_funds_flow）。 */
    public static final int DEFAULT_ACCOUNT_FUNDS_STREAM = 1_600;
    /** 行情队列 Stream ID（单条，Order Slot update 线程 → marketdata 模块）。 */
    public static final int DEFAULT_MARKET_DATA_STREAM = 1_700;
    /** 盘口快照队列 Stream ID（单条，Order Slot update 线程 → websocket 模块）。 */
    public static final int DEFAULT_ORDER_BOOK_STREAM = 1_800;
    /** 最新 K 线队列 Stream ID（单条，marketdata 模块 → websocket 模块）。 */
    public static final int DEFAULT_KLINE_STREAM = 1_900;
    /** 委托通知队列 Stream ID（单条，Order update 线程 → websocket 模块，best-effort）。 */
    public static final int DEFAULT_ORDER_NOTIFY_STREAM = 1_950;
    /** Order settle ack 控制流 Stream ID（单条，Order update → WAL；不写 WAL）。 */
    public static final int DEFAULT_ORDER_SETTLE_ACK_STREAM = 3_102;
    /**
     * 拆分前统一 Order 入口队列的兼容常量；当前等同于 insert 队列起始值。
     *
     * @deprecated 使用 {@link #DEFAULT_ORDER_INSERT_STREAM_BASE} / {@link #DEFAULT_ORDER_UPDATE_STREAM_BASE}
     */
    @Deprecated
    public static final int DEFAULT_ORDER_REQUEST_STREAM_BASE = DEFAULT_ORDER_INSERT_STREAM_BASE;
    /** Account 命令队列起始 Stream ID（2000~2001）。 */
    public static final int DEFAULT_ACCOUNT_REQUEST_STREAM_BASE = 2_000;
    /** Account admin 应答流起始 Stream ID（2100~2101）。 */
    public static final int DEFAULT_ACCOUNT_REPLY_STREAM_BASE = 2_100;
    /** Order Submit WAL 入口队列（Gateway 新单/撤单 → WAL 模块）。 */
    public static final int DEFAULT_ORDER_SUBMIT_WAL_STREAM = 3_000;
    /** Order Freeze-Ack WAL 入口队列（Account 冻结回执 → WAL 模块）。 */
    public static final int DEFAULT_ORDER_FREEZE_ACK_WAL_STREAM = 3_001;
    /** Account Freeze WAL 入口队列（Order insert 新单冻结命令 → WAL 模块）。 */
    public static final int DEFAULT_ACCOUNT_FREEZE_WAL_STREAM = 3_100;
    /** Account Settle WAL 入口队列（Order update 解冻/结算合批 + Admin 充值 → WAL 模块）。 */
    public static final int DEFAULT_ACCOUNT_SETTLE_WAL_STREAM = 3_101;

    /**
     * 兼容增加委托通知队列之前的 18 参数构造：委托通知队列使用默认 Stream ID（1950）。
     */
    public SlotStreamTopology(
            int orderSlotCount,
            int orderInsertStreamBase,
            int orderUpdateStreamBase,
            int orderReplyStreamBase,
            int orderHistoryStreamBase,
            int orderTradeStreamBase,
            int accountSlotCount,
            int accountRequestStreamBase,
            int accountReplyStreamBase,
            int orderSubmitWalStream,
            int orderFreezeAckWalStream,
            int accountFreezeWalStream,
            int accountSettleWalStream,
            int accountFundsStream,
            int marketDataStream,
            int orderBookStream,
            int klineStream,
            int orderSettleAckStream) {
        this(orderSlotCount, orderInsertStreamBase, orderUpdateStreamBase,
                orderReplyStreamBase, orderHistoryStreamBase, orderTradeStreamBase,
                accountSlotCount, accountRequestStreamBase, accountReplyStreamBase,
                orderSubmitWalStream, orderFreezeAckWalStream,
                accountFreezeWalStream, accountSettleWalStream, accountFundsStream,
                marketDataStream, orderBookStream, klineStream, orderSettleAckStream,
                DEFAULT_ORDER_NOTIFY_STREAM);
    }

    /**
     * 兼容增加 Order settle ack 控制流之前的 17 参数构造：该控制流使用默认 Stream ID。
     */
    public SlotStreamTopology(
            int orderSlotCount,
            int orderInsertStreamBase,
            int orderUpdateStreamBase,
            int orderReplyStreamBase,
            int orderHistoryStreamBase,
            int orderTradeStreamBase,
            int accountSlotCount,
            int accountRequestStreamBase,
            int accountReplyStreamBase,
            int orderSubmitWalStream,
            int orderFreezeAckWalStream,
            int accountFreezeWalStream,
            int accountSettleWalStream,
            int accountFundsStream,
            int marketDataStream,
            int orderBookStream,
            int klineStream) {
        this(orderSlotCount, orderInsertStreamBase, orderUpdateStreamBase,
                orderReplyStreamBase, orderHistoryStreamBase, orderTradeStreamBase,
                accountSlotCount, accountRequestStreamBase, accountReplyStreamBase,
                orderSubmitWalStream, orderFreezeAckWalStream,
                accountFreezeWalStream, accountSettleWalStream, accountFundsStream,
                marketDataStream, orderBookStream, klineStream,
                DEFAULT_ORDER_SETTLE_ACK_STREAM);
    }

    /**
     * 兼容增加最新 K 线队列之前的 16 参数构造：最新 K 线队列使用默认 Stream ID。
     */
    public SlotStreamTopology(
            int orderSlotCount,
            int orderInsertStreamBase,
            int orderUpdateStreamBase,
            int orderReplyStreamBase,
            int orderHistoryStreamBase,
            int orderTradeStreamBase,
            int accountSlotCount,
            int accountRequestStreamBase,
            int accountReplyStreamBase,
            int orderSubmitWalStream,
            int orderFreezeAckWalStream,
            int accountFreezeWalStream,
            int accountSettleWalStream,
            int accountFundsStream,
            int marketDataStream,
            int orderBookStream) {
        this(orderSlotCount, orderInsertStreamBase, orderUpdateStreamBase,
                orderReplyStreamBase, orderHistoryStreamBase, orderTradeStreamBase,
                accountSlotCount, accountRequestStreamBase, accountReplyStreamBase,
                orderSubmitWalStream, orderFreezeAckWalStream,
                accountFreezeWalStream, accountSettleWalStream, accountFundsStream,
                marketDataStream, orderBookStream, DEFAULT_KLINE_STREAM);
    }

    /**
     * 兼容增加盘口快照队列之前的 15 参数构造：盘口快照队列使用默认 Stream ID。
     */
    public SlotStreamTopology(
            int orderSlotCount,
            int orderInsertStreamBase,
            int orderUpdateStreamBase,
            int orderReplyStreamBase,
            int orderHistoryStreamBase,
            int orderTradeStreamBase,
            int accountSlotCount,
            int accountRequestStreamBase,
            int accountReplyStreamBase,
            int orderSubmitWalStream,
            int orderFreezeAckWalStream,
            int accountFreezeWalStream,
            int accountSettleWalStream,
            int accountFundsStream,
            int marketDataStream) {
        this(orderSlotCount, orderInsertStreamBase, orderUpdateStreamBase,
                orderReplyStreamBase, orderHistoryStreamBase, orderTradeStreamBase,
                accountSlotCount, accountRequestStreamBase, accountReplyStreamBase,
                orderSubmitWalStream, orderFreezeAckWalStream,
                accountFreezeWalStream, accountSettleWalStream,
                accountFundsStream, marketDataStream, DEFAULT_ORDER_BOOK_STREAM);
    }

    /**
     * 兼容增加行情队列之前的 14 参数构造：行情队列使用默认 Stream ID。
     */
    public SlotStreamTopology(
            int orderSlotCount,
            int orderInsertStreamBase,
            int orderUpdateStreamBase,
            int orderReplyStreamBase,
            int orderHistoryStreamBase,
            int orderTradeStreamBase,
            int accountSlotCount,
            int accountRequestStreamBase,
            int accountReplyStreamBase,
            int orderSubmitWalStream,
            int orderFreezeAckWalStream,
            int accountFreezeWalStream,
            int accountSettleWalStream,
            int accountFundsStream) {
        this(orderSlotCount, orderInsertStreamBase, orderUpdateStreamBase,
                orderReplyStreamBase, orderHistoryStreamBase, orderTradeStreamBase,
                accountSlotCount, accountRequestStreamBase, accountReplyStreamBase,
                orderSubmitWalStream, orderFreezeAckWalStream,
                accountFreezeWalStream, accountSettleWalStream,
                accountFundsStream, DEFAULT_MARKET_DATA_STREAM, DEFAULT_ORDER_BOOK_STREAM,
                DEFAULT_KLINE_STREAM);
    }

    /**
     * 兼容增加资金流水流之前的 13 参数构造：资金流水流使用默认 Stream ID。
     */
    public SlotStreamTopology(
            int orderSlotCount,
            int orderInsertStreamBase,
            int orderUpdateStreamBase,
            int orderReplyStreamBase,
            int orderHistoryStreamBase,
            int orderTradeStreamBase,
            int accountSlotCount,
            int accountRequestStreamBase,
            int accountReplyStreamBase,
            int orderSubmitWalStream,
            int orderFreezeAckWalStream,
            int accountFreezeWalStream,
            int accountSettleWalStream) {
        this(orderSlotCount, orderInsertStreamBase, orderUpdateStreamBase,
                orderReplyStreamBase, orderHistoryStreamBase, orderTradeStreamBase,
                accountSlotCount, accountRequestStreamBase, accountReplyStreamBase,
                orderSubmitWalStream, orderFreezeAckWalStream,
                accountFreezeWalStream, accountSettleWalStream,
                DEFAULT_ACCOUNT_FUNDS_STREAM, DEFAULT_MARKET_DATA_STREAM,
                DEFAULT_ORDER_BOOK_STREAM, DEFAULT_KLINE_STREAM);
    }

    /**
     * 兼容增加委托历史流之前的 11 参数构造：历史流使用默认起始值。
     */
    public SlotStreamTopology(
            int orderSlotCount,
            int orderInsertStreamBase,
            int orderUpdateStreamBase,
            int orderReplyStreamBase,
            int accountSlotCount,
            int accountRequestStreamBase,
            int accountReplyStreamBase,
            int orderSubmitWalStream,
            int orderFreezeAckWalStream,
            int accountFreezeWalStream,
            int accountSettleWalStream) {
        this(orderSlotCount, orderInsertStreamBase, orderUpdateStreamBase,
                orderReplyStreamBase, DEFAULT_ORDER_HISTORY_STREAM_BASE,
                DEFAULT_ORDER_TRADE_STREAM_BASE,
                accountSlotCount, accountRequestStreamBase, accountReplyStreamBase,
                orderSubmitWalStream, orderFreezeAckWalStream,
                accountFreezeWalStream, accountSettleWalStream,
                DEFAULT_ACCOUNT_FUNDS_STREAM);
    }

    /**
     * 兼容增加成交流之前的 12 参数构造：成交流使用默认起始值。
     */
    public SlotStreamTopology(
            int orderSlotCount,
            int orderInsertStreamBase,
            int orderUpdateStreamBase,
            int orderReplyStreamBase,
            int orderHistoryStreamBase,
            int accountSlotCount,
            int accountRequestStreamBase,
            int accountReplyStreamBase,
            int orderSubmitWalStream,
            int orderFreezeAckWalStream,
            int accountFreezeWalStream,
            int accountSettleWalStream) {
        this(orderSlotCount, orderInsertStreamBase, orderUpdateStreamBase,
                orderReplyStreamBase, orderHistoryStreamBase,
                DEFAULT_ORDER_TRADE_STREAM_BASE,
                accountSlotCount, accountRequestStreamBase, accountReplyStreamBase,
                orderSubmitWalStream, orderFreezeAckWalStream,
                accountFreezeWalStream, accountSettleWalStream,
                DEFAULT_ACCOUNT_FUNDS_STREAM);
    }

    /**
     * 兼容 6 参数构造：insert 使用旧统一入口起始值，update 使用默认 1200 起始值，
     * 四条 WAL 队列使用默认 Stream ID。
     */
    public SlotStreamTopology(
            int orderSlotCount,
            int orderInsertStreamBase,
            int orderReplyStreamBase,
            int accountSlotCount,
            int accountRequestStreamBase,
            int accountReplyStreamBase) {
        this(orderSlotCount, orderInsertStreamBase, DEFAULT_ORDER_UPDATE_STREAM_BASE,
                orderReplyStreamBase, accountSlotCount,
                accountRequestStreamBase, accountReplyStreamBase,
                DEFAULT_ORDER_SUBMIT_WAL_STREAM, DEFAULT_ORDER_FREEZE_ACK_WAL_STREAM,
                DEFAULT_ACCOUNT_FREEZE_WAL_STREAM, DEFAULT_ACCOUNT_SETTLE_WAL_STREAM);
    }

    /**
     * 兼容拆分前的 10 参数构造（入口起始值作为 insert 起始值）；update 使用默认 1200 起始值。
     */
    public SlotStreamTopology(
            int orderSlotCount,
            int orderInsertStreamBase,
            int orderReplyStreamBase,
            int accountSlotCount,
            int accountRequestStreamBase,
            int accountReplyStreamBase,
            int orderSubmitWalStream,
            int orderFreezeAckWalStream,
            int accountFreezeWalStream,
            int accountSettleWalStream) {
        this(orderSlotCount, orderInsertStreamBase, DEFAULT_ORDER_UPDATE_STREAM_BASE,
                orderReplyStreamBase, accountSlotCount,
                accountRequestStreamBase, accountReplyStreamBase,
                orderSubmitWalStream, orderFreezeAckWalStream,
                accountFreezeWalStream, accountSettleWalStream);
    }

    public SlotStreamTopology {
        SlotRouter.checkSlotCount(orderSlotCount);
        SlotRouter.checkSlotCount(accountSlotCount);
        if (orderInsertStreamBase <= 0 || orderUpdateStreamBase <= 0
                || orderReplyStreamBase <= 0 || orderHistoryStreamBase <= 0
                || orderTradeStreamBase <= 0
                || accountRequestStreamBase <= 0 || accountReplyStreamBase <= 0
                || orderSubmitWalStream <= 0 || orderFreezeAckWalStream <= 0
                || accountFreezeWalStream <= 0 || accountSettleWalStream <= 0
                || accountFundsStream <= 0 || marketDataStream <= 0
                || orderBookStream <= 0 || klineStream <= 0
                || orderSettleAckStream <= 0 || orderNotifyStream <= 0) {
            throw new IllegalArgumentException("stream base ids must be > 0");
        }
        requireAllDisjoint(
                orderSlotCount, orderInsertStreamBase, orderUpdateStreamBase, orderReplyStreamBase,
                orderHistoryStreamBase, orderTradeStreamBase,
                accountSlotCount, accountRequestStreamBase, accountReplyStreamBase,
                orderSubmitWalStream, orderFreezeAckWalStream,
                accountFreezeWalStream, accountSettleWalStream, accountFundsStream,
                marketDataStream, orderBookStream, klineStream, orderSettleAckStream,
                orderNotifyStream);
    }

    /** 默认 2 + 2 Slot 布局 + 四条 WAL 入口队列。 */
    public static SlotStreamTopology defaults() {
        return new SlotStreamTopology(
                DEFAULT_ORDER_SLOT_COUNT,
                DEFAULT_ORDER_INSERT_STREAM_BASE,
                DEFAULT_ORDER_UPDATE_STREAM_BASE,
                DEFAULT_ORDER_REPLY_STREAM_BASE,
                DEFAULT_ORDER_HISTORY_STREAM_BASE,
                DEFAULT_ORDER_TRADE_STREAM_BASE,
                DEFAULT_ACCOUNT_SLOT_COUNT,
                DEFAULT_ACCOUNT_REQUEST_STREAM_BASE,
                DEFAULT_ACCOUNT_REPLY_STREAM_BASE,
                DEFAULT_ORDER_SUBMIT_WAL_STREAM,
                DEFAULT_ORDER_FREEZE_ACK_WAL_STREAM,
                DEFAULT_ACCOUNT_FREEZE_WAL_STREAM,
                DEFAULT_ACCOUNT_SETTLE_WAL_STREAM,
                DEFAULT_ACCOUNT_FUNDS_STREAM,
                DEFAULT_MARKET_DATA_STREAM,
                DEFAULT_ORDER_BOOK_STREAM,
                DEFAULT_KLINE_STREAM,
                DEFAULT_ORDER_SETTLE_ACK_STREAM,
                DEFAULT_ORDER_NOTIFY_STREAM);
    }

    /** 单 Slot 兼容布局（升级前的 1001/1007 + 1002/1003）。 */
    public static SlotStreamTopology single(
            int orderRequestStream, int orderReplyStream,
            int accountRequestStream, int accountReplyStream) {
        return single(orderRequestStream, orderReplyStream,
                accountRequestStream, accountReplyStream,
                DEFAULT_ORDER_SUBMIT_WAL_STREAM, DEFAULT_ORDER_FREEZE_ACK_WAL_STREAM,
                DEFAULT_ACCOUNT_FREEZE_WAL_STREAM, DEFAULT_ACCOUNT_SETTLE_WAL_STREAM);
    }

    /** 单 Slot 兼容布局，并指定四条 WAL 入口队列；update 使用默认 1200 起始值。 */
    public static SlotStreamTopology single(
            int orderRequestStream, int orderReplyStream,
            int accountRequestStream, int accountReplyStream,
            int orderSubmitWalStream, int orderFreezeAckWalStream,
            int accountFreezeWalStream, int accountSettleWalStream) {
        return new SlotStreamTopology(
                1, orderRequestStream, DEFAULT_ORDER_UPDATE_STREAM_BASE, orderReplyStream,
                1, accountRequestStream, accountReplyStream,
                orderSubmitWalStream, orderFreezeAckWalStream,
                accountFreezeWalStream, accountSettleWalStream);
    }

    /** Order Slot {@code slot} 的 insert 入口队列（只承载 newOrder）。 */
    public int orderInsertStream(int slot) {
        return stream(orderInsertStreamBase, slot, orderSlotCount, "order insert slot");
    }

    /** Order Slot {@code slot} 的 update 入口队列（承载 freezeAck / cancelOrder）。 */
    public int orderUpdateStream(int slot) {
        return stream(orderUpdateStreamBase, slot, orderSlotCount, "order update slot");
    }

    /**
     * 拆分前统一入口队列的兼容访问器，当前返回 insert 队列 Stream。
     *
     * @deprecated 使用 {@link #orderInsertStream(int)} 或 {@link #orderUpdateStream(int)}
     */
    @Deprecated
    public int orderRequestStream(int slot) {
        return orderInsertStream(slot);
    }

    /** Order Slot {@code slot} 的结果流（Matching Worker → Gateway）。 */
    public int orderReplyStream(int slot) {
        return stream(orderReplyStreamBase, slot, orderSlotCount, "order slot");
    }

    /** Order Slot {@code slot} 的委托终态历史流（Order Worker → history 模块）。 */
    public int orderHistoryStream(int slot) {
        return stream(orderHistoryStreamBase, slot, orderSlotCount, "order history slot");
    }

    /** Order Slot {@code slot} 的撮合成交流（Order Worker → history 模块，写 mf_trade）。 */
    public int orderTradeStream(int slot) {
        return stream(orderTradeStreamBase, slot, orderSlotCount, "order trade slot");
    }

    /** Account Slot {@code slot} 的命令队列（Order → Account Worker；admin 充值也走这里）。 */
    public int accountRequestStream(int slot) {
        return stream(accountRequestStreamBase, slot, accountSlotCount, "account slot");
    }

    /** Account Slot {@code slot} 的 admin 应答流（Account Worker → Admin 充值回执）。 */
    public int accountReplyStream(int slot) {
        return stream(accountReplyStreamBase, slot, accountSlotCount, "account slot");
    }

    /** Account 资金流水流（各 Account Slot → history 模块，写 mf_funds_flow）。 */
    public int accountFundsStream() {
        return accountFundsStream;
    }

    /** 行情队列（Order update 线程 → marketdata 模块，聚合行情）。 */
    public int marketDataStream() {
        return marketDataStream;
    }

    /** 盘口快照队列（Order update 线程 → websocket 模块，前 N 档盘口快照）。 */
    public int orderBookStream() {
        return orderBookStream;
    }

    /** 最新 K 线队列（marketdata 模块 → websocket 模块，当前周期 K 线快照）。 */
    public int klineStream() {
        return klineStream;
    }

    /** Order settle ack 控制流（Order update → WAL，仅更新 consumed 进度，不写 WAL）。 */
    public int orderSettleAckStream() {
        return orderSettleAckStream;
    }

    /** 委托通知队列（Order update 线程 → websocket 模块，best-effort 实时通知）。 */
    public int orderNotifyStream() {
        return orderNotifyStream;
    }

    /** 全部 Order insert 入口队列（升序）。 */
    public int[] orderInsertStreams() {
        return streams(orderInsertStreamBase, orderSlotCount);
    }

    /** 全部 Order update 入口队列（升序）。 */
    public int[] orderUpdateStreams() {
        return streams(orderUpdateStreamBase, orderSlotCount);
    }

    /** 全部 Order 委托终态历史流（升序）。 */
    public int[] orderHistoryStreams() {
        return streams(orderHistoryStreamBase, orderSlotCount);
    }

    /** 全部 Order 撮合成交流（升序）。 */
    public int[] orderTradeStreams() {
        return streams(orderTradeStreamBase, orderSlotCount);
    }

    /** @deprecated 使用 {@link #orderInsertStreams()} 或 {@link #orderUpdateStreams()} */
    @Deprecated
    public int[] orderRequestStreams() {
        return orderInsertStreams();
    }

    /** 全部 Account 命令队列（升序）。 */
    public int[] accountRequestStreams() {
        return streams(accountRequestStreamBase, accountSlotCount);
    }

    /** 单 Slot 部署判定：此时并行链路退化为与升级前一致的串行路径。 */
    public boolean singleSlot() {
        return orderSlotCount == 1 && accountSlotCount == 1;
    }

    private static int stream(int base, int slot, int slotCount, String what) {
        if (slot < 0 || slot >= slotCount) {
            throw new IllegalArgumentException(
                    "invalid " + what + ": " + slot + " (slotCount=" + slotCount + ")");
        }
        return base + slot;
    }

    private static int[] streams(int base, int slotCount) {
        int[] result = new int[slotCount];
        for (int slot = 0; slot < slotCount; slot++) {
            result[slot] = base + slot;
        }
        return result;
    }

    private static void requireAllDisjoint(
            int orderSlotCount,
            int orderInsertStreamBase,
            int orderUpdateStreamBase,
            int orderReplyStreamBase,
            int orderHistoryStreamBase,
            int orderTradeStreamBase,
            int accountSlotCount,
            int accountRequestStreamBase,
            int accountReplyStreamBase,
            int orderSubmitWalStream,
            int orderFreezeAckWalStream,
            int accountFreezeWalStream,
            int accountSettleWalStream,
            int accountFundsStream,
            int marketDataStream,
            int orderBookStream,
            int klineStream,
            int orderSettleAckStream,
            int orderNotifyStream) {
        String[] names = {
                "order insert", "order update", "order reply", "order history", "order trade",
                "account request", "account reply",
                "order submit wal", "order freeze-ack wal",
                "account freeze wal", "account settle wal",
                "account funds", "market data", "order book", "kline", "order settle ack",
                "order notify",
        };
        int[] bases = {
                orderInsertStreamBase, orderUpdateStreamBase, orderReplyStreamBase,
                orderHistoryStreamBase, orderTradeStreamBase,
                accountRequestStreamBase, accountReplyStreamBase,
                orderSubmitWalStream, orderFreezeAckWalStream,
                accountFreezeWalStream, accountSettleWalStream, accountFundsStream,
                marketDataStream, orderBookStream, klineStream, orderSettleAckStream,
                orderNotifyStream,
        };
        int[] counts = {
                orderSlotCount, orderSlotCount, orderSlotCount, orderSlotCount, orderSlotCount,
                accountSlotCount, accountSlotCount,
                1, 1, 1, 1, 1, 1, 1, 1, 1,
                1,
        };
        for (int i = 0; i < bases.length; i++) {
            for (int j = i + 1; j < bases.length; j++) {
                requireDisjoint(names[i], bases[i], counts[i], names[j], bases[j], counts[j]);
            }
        }
    }

    private static void requireDisjoint(
            String leftName, int leftBase, int leftCount,
            String rightName, int rightBase, int rightCount) {
        int leftEnd = leftBase + leftCount - 1;
        int rightEnd = rightBase + rightCount - 1;
        boolean overlaps = leftBase <= rightEnd && rightBase <= leftEnd;
        if (overlaps) {
            throw new IllegalArgumentException(
                    "stream ranges overlap: " + leftName + " [" + leftBase + ".." + leftEnd
                            + "] vs " + rightName + " [" + rightBase + ".." + rightEnd + "]");
        }
    }

    @Override
    public String toString() {
        return "SlotStreamTopology{orderSlots=" + orderSlotCount
                + ", orderInsert=" + Arrays.toString(orderInsertStreams())
                + ", orderUpdate=" + Arrays.toString(orderUpdateStreams())
                + ", orderHistory=" + Arrays.toString(orderHistoryStreams())
                + ", orderTrade=" + Arrays.toString(orderTradeStreams())
                + ", accountSlots=" + accountSlotCount
                + ", accountReq=" + Arrays.toString(accountRequestStreams())
                + ", orderSubmitWal=" + orderSubmitWalStream
                + ", orderFreezeAckWal=" + orderFreezeAckWalStream
                + ", accountFreezeWal=" + accountFreezeWalStream
                + ", accountSettleWal=" + accountSettleWalStream
                + ", accountFunds=" + accountFundsStream
                + ", marketData=" + marketDataStream
                + ", orderBook=" + orderBookStream
                + ", kline=" + klineStream
                + ", orderSettleAck=" + orderSettleAckStream
                + ", orderNotify=" + orderNotifyStream
                + '}';
    }
}
