package com.exchange.bootstrap.service;

import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderSummary;
import com.exchange.common.context.OrderLaneContext;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.common.entity.OrderRecord;
import com.exchange.common.routing.SlotRouter;
import com.exchange.common.history.HistoryBatchBuffer;
import com.exchange.common.history.HistorySink;
import com.exchange.common.history.OrderHistoryRecord;
import com.exchange.common.history.OrderHistoryRecordPool;
import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.history.TradeHistoryRecordPool;
import com.exchange.common.market.MarketDataTick;
import com.exchange.common.market.OrderBookSnapshot;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.metrics.FlowTiming;
import com.exchange.common.notify.OrderNotificationRecord;
import com.exchange.common.rpc.AccountCommandBatchCodec;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.common.rpc.FreezeBatchRecordCodec;
import com.exchange.common.rpc.MarketDataTickCodec;
import com.exchange.common.rpc.OrderBookSnapshotCodec;
import com.exchange.common.rpc.OrderHistoryBatchCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderNotificationBatchCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.common.rpc.SettleAckBatchRecordCodec;
import com.exchange.common.rpc.SettleBatchRecordCodec;
import com.exchange.common.rpc.TradeHistoryBatchCodec;
import com.exchange.common.rpc.RestartReplayControlRecords;
import com.exchange.common.time.HighResClock;
import com.exchange.marketdata.stream.MarketDataAggregator;
import com.exchange.order.entrust.AsyncAccountPort;
import com.exchange.order.entrust.OrderHistorySink;
import com.exchange.order.entrust.OrderNotificationSink;
import com.exchange.order.entrust.OrderService;
import com.exchange.order.entrust.TradeHistorySink;
import com.exchange.order.entrust.impl.OrderServiceImpl;
import com.exchange.order.backup.OrderBackupCodec;
import com.exchange.order.backup.OrderBackupState;
import com.exchange.order.slot.OrderSlotGrouping;
import com.exchange.order.slot.OrderSlotLaneExecutor;
import com.exchange.transport.aeron.AeronIdleStrategies;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.restart.WalRestartReplayer;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * Order 服务的并行异步入口：每个 Order Slot 有相互独立的 insert/update 入口队列和各自固定
 * 的消费线程（设计文档 §2.4 / §4）。
 *
 * <p>每个 Order Slot i：</p>
 * <ul>
 *   <li>订阅自己的 insert 队列 {@code 1000+i} 与 update 队列 {@code 1200+i}（由 WAL 模块
 *       写入，消息是 {@link OrderSlotBatchCodec} 的 insert/update 单列表批次）；insert 队列
 *       只承载 newOrder，update 队列承载 freezeAck 与 cancelOrder；</li>
 *   <li>共享一条行情队列 {@code marketdata.stream}（默认 1700）：update 线程把本批
 *       freezeAck 撮合产生的成交记录集按交易对聚合为 OHLC/总数量/总金额行情发往 marketdata
 *       模块消费；</li>
 *   <li>每个 Slot 有固定的 {@code order-slot-i-insert}、{@code order-slot-i-update}
 *       两条执行线程。两条线程各自轮询自己的入口队列、解码单列表批次并执行，互不等待；
 *       各自收集并推送历史事件、委托通知与 Account 账单（insert 冻结账单→3100；update 解冻+结算合批→3101）。insert 线程持续处理
 *       新单与冻结请求，update 线程持续处理冻结回执、撤单和撮合。</li>
 * </ul>
 *
 * <p>insert 线程收到新单后只做“以 FREEZE_PENDING 状态写入 orders + 收集冻结请求”，
 * 不等待冻结回执；update 线程独占冻结回执、撤单和撮合，订单仍为 FREEZE_PENDING 时撤单直接忽略。
 * 出站队列背压时阻塞
 * 重试发送；委托通知队列（Stream 1950）是 best-effort 例外：无订阅者/背压直接丢弃，
 * 不阻塞 Order 主线程。收到 {@code FREEZE_ACK} 成功后进入撮合并生成结算账单，同时通过委托通知
 * 队列（Stream 1950）推送 NEW/成交/撤单/拒绝等状态变更（设计文档 §4 的完整消息流）；
 * 所有出站批次在当前入站批次执行完后统一发送。</p>
 */
public final class AeronOrderServer implements AutoCloseable {

    private static final Logger LOG = System.getLogger(AeronOrderServer.class.getName());

    /** 盘口快照默认档位数：update 线程每批盘口变化后为每个交易对读取前 20 档。 */
    public static final int DEFAULT_ORDER_BOOK_DEPTH = 20;

    private final SlotAgent[] agents;
    private final Publication accountFreezeWalPublication;
    private final Publication accountSettleWalPublication;
    /** Order update → WAL 的 settle ack 控制流（只更新 consumed，不写 WAL）。 */
    private final Publication settleAckPublication;
    private final Publication marketDataPublication;
    private final Publication orderBookPublication;
    /** Order update → websocket 的委托通知队列（best-effort，不阻塞撮合线程）。 */
    private final Publication orderNotifyPublication;
    private final int orderBookDepth;
    private final int accountSlotCount;
    private final Aeron ownedAeron;
    private final long startedNanos = System.nanoTime();
    private boolean agentsStarted;

    private AeronOrderServer(
            SlotAgent[] agents,
            Publication accountFreezeWalPublication,
            Publication accountSettleWalPublication,
            Publication settleAckPublication,
            Publication marketDataPublication,
            Publication orderBookPublication,
            Publication orderNotifyPublication,
            int orderBookDepth,
            int accountSlotCount,
            Aeron ownedAeron) {
        this.agents = agents;
        this.accountFreezeWalPublication = accountFreezeWalPublication;
        this.accountSettleWalPublication = accountSettleWalPublication;
        this.settleAckPublication = settleAckPublication;
        this.marketDataPublication = marketDataPublication;
        this.orderBookPublication = orderBookPublication;
        this.orderNotifyPublication = orderNotifyPublication;
        this.orderBookDepth = orderBookDepth;
        this.accountSlotCount = accountSlotCount;
        this.ownedAeron = ownedAeron;
    }

    /**
     * 在已有的共享 {@link Aeron} 上创建所有 Order Slot 的 Worker，但尚未启动消费线程。
     *
     * @param engineSpecs        全部交易对及撮合引擎容量（按 {@code symbolId mod orderSlotCount} 分片）
     */
    public static AeronOrderServer start(
            Aeron aeron,
            AeronSettings settings,
            Map<Integer, OrderService.EngineSpec> engineSpecs,
            HistorySink history) {
        return start(aeron, settings, engineSpecs, history, DEFAULT_ORDER_BOOK_DEPTH);
    }

    /**
     * 在已有的共享 {@link Aeron} 上启动所有 Order Slot 的 Worker，并指定发布到盘口快照队列的
     * 单边档位数（默认 {@value #DEFAULT_ORDER_BOOK_DEPTH}）。
     */
    public static AeronOrderServer create(
            Aeron aeron,
            AeronSettings settings,
            Map<Integer, OrderService.EngineSpec> engineSpecs,
            HistorySink history,
            int orderBookDepth) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (settings == null) {
            throw new IllegalArgumentException("settings must not be null");
        }
        if (orderBookDepth <= 0) {
            throw new IllegalArgumentException("orderBookDepth must be > 0: " + orderBookDepth);
        }
        int orderSlotCount = settings.orderSlotCount();
        int accountSlotCount = settings.accountSlotCount();
        List<Map<Integer, OrderService.EngineSpec>> grouped =
                OrderSlotGrouping.groupBySlot(engineSpecs, orderSlotCount);
        Publication accountFreezeWalPublication = null;
        Publication accountSettleWalPublication = null;
        Publication settleAckPublication = null;
        Publication marketDataPublication = null;
        Publication orderBookPublication = null;
        Publication orderNotifyPublication = null;
        SlotAgent[] agents = new SlotAgent[orderSlotCount];
        try {
            accountFreezeWalPublication = aeron.addPublication(
                    settings.channel(), settings.accountFreezeWalStream());
            accountSettleWalPublication = aeron.addPublication(
                    settings.channel(), settings.accountSettleWalStream());
            settleAckPublication = aeron.addPublication(
                    settings.channel(), settings.orderSettleAckStream());
            marketDataPublication = aeron.addPublication(
                    settings.channel(), settings.marketDataStream());
            orderBookPublication = aeron.addPublication(
                    settings.channel(), settings.orderBookStream());
            orderNotifyPublication = aeron.addPublication(
                    settings.channel(), settings.orderNotifyStream());
            for (int slot = 0; slot < orderSlotCount; slot++) {
                Subscription insertIngress = aeron.addSubscription(
                        settings.channel(), settings.orderInsertStream(slot));
                Subscription updateIngress = aeron.addSubscription(
                        settings.channel(), settings.orderUpdateStream(slot));
                Publication orderHistory = aeron.addPublication(
                        settings.channel(), settings.orderHistoryStream(slot));
                Publication tradeHistory = aeron.addPublication(
                        settings.channel(), settings.orderTradeStream(slot));
                agents[slot] = new SlotAgent(
                        slot,
                        insertIngress,
                        updateIngress,
                        orderHistory,
                        tradeHistory,
                        accountFreezeWalPublication,
                        accountSettleWalPublication,
                        settleAckPublication,
                        marketDataPublication,
                        orderBookPublication,
                        orderNotifyPublication,
                        orderBookDepth,
                        grouped.get(slot),
                        history);
            }
        } catch (RuntimeException e) {
            for (SlotAgent agent : agents) {
                if (agent != null) {
                    agent.close();
                }
            }
            closeAll(new Object[] {
                    accountFreezeWalPublication, accountSettleWalPublication,
                    settleAckPublication,
                    marketDataPublication, orderBookPublication, orderNotifyPublication});
            throw e;
        }
        AeronOrderServer server = new AeronOrderServer(
                agents, accountFreezeWalPublication, accountSettleWalPublication,
                settleAckPublication, marketDataPublication, orderBookPublication,
                orderNotifyPublication, orderBookDepth, accountSlotCount, null);
        return server;
    }

    /**
     * 创建并立即启动所有 Order Slot 消费者。生产启动需要在消费者启动前完成 WAL 回放时，
     * 使用 {@link #create}，完成恢复后再调用 {@link #startAgents()}。
     */
    public static AeronOrderServer start(
            Aeron aeron,
            AeronSettings settings,
            Map<Integer, OrderService.EngineSpec> engineSpecs,
            HistorySink history,
            int orderBookDepth) {
        AeronOrderServer server = create(aeron, settings, engineSpecs, history, orderBookDepth);
        server.startAgents();
        return server;
    }

    /** 自建 Aeron 的便捷版本（Order 进程独立部署时使用）。 */
    public static AeronOrderServer start(
            AeronSettings settings,
            Map<Integer, OrderService.EngineSpec> engineSpecs,
            HistorySink history) {
        return start(settings, engineSpecs, history, DEFAULT_ORDER_BOOK_DEPTH);
    }

    /** 自建 Aeron 的便捷版本，并指定盘口快照档位数。 */
    public static AeronOrderServer start(
            AeronSettings settings,
            Map<Integer, OrderService.EngineSpec> engineSpecs,
            HistorySink history,
            int orderBookDepth) {
        Aeron aeron = AeronSupport.connect(settings.aeronDir());
        try {
            AeronOrderServer server =
                    start(aeron, settings, engineSpecs, history, orderBookDepth);
            AeronOrderServer owned = new AeronOrderServer(
                    server.agents, server.accountFreezeWalPublication,
                    server.accountSettleWalPublication, server.settleAckPublication,
                    server.marketDataPublication,
                    server.orderBookPublication, server.orderNotifyPublication,
                    server.orderBookDepth,
                    server.accountSlotCount, aeron);
            owned.agentsStarted = true;
            return owned;
        } catch (RuntimeException e) {
            aeron.close();
            throw e;
        }
    }

    /**
     * 启动固定的 insert/update 消费线程；只允许在启动恢复完成后调用一次。
     *
     * <p>此方法不清空入口队列，也不做恢复。生产启动必须先完成 WAL 重启回放、清队列和完成
     * 通知，再调用本方法，避免消费者在状态尚未恢复时处理旧队列或新分发批次。</p>
     */
    public synchronized void startAgents() {
        if (agentsStarted) {
            return;
        }
        agentsStarted = true;
        for (SlotAgent agent : agents) {
            agent.start();
        }
    }

    /** 尚未启动消费者时用备份/创世状态替换指定 Slot 的内存状态。 */
    public WalRestartReplayer.Target<AeronReplayOutput> recoveryTarget(int slot) {
        if (slot < 0 || slot >= agents.length) {
            throw new IllegalArgumentException("order slot out of range: " + slot);
        }
        if (agentsStarted) {
            throw new IllegalStateException(
                    "order consumers are already running; recovery must happen before startAgents");
        }
        SlotAgent agent = agents[slot];
        return new WalRestartReplayer.Target<>() {
            @Override
            public void restoreGenesis() {
                agent.restoreGenesis();
            }

            @Override
            public void restoreBackup(BackupRecord record, String backupJson) {
                agent.restoreBackup(record, backupJson);
            }

            @Override
            public void replay(WalBatchRecord batch, Consumer<AeronReplayOutput> outputs) {
                agent.replay(batch, outputs);
            }
        };
    }

    /**
     * 丢弃已经进入本服务入口 Aeron 订阅但尚未处理的消息。只能在消费者启动前、WAL 重启
     * 申请关闭上游后调用；先等待订阅 image 建立，避免 image 晚建立时又把历史位置带入正式消费。
     */
    public void clearIngressQueues() {
        if (agentsStarted) {
            throw new IllegalStateException(
                    "order consumers are already running; cannot clear ingress queues");
        }
        for (SlotAgent agent : agents) {
            agent.clearIngressQueues();
        }
    }

    /** 在收到 WAL 重启完成通知后，把回放暂存的 Aeron 消息按原顺序写出。 */
    public void flushRecoveredOutputs(List<AeronReplayOutput> outputs) {
        for (AeronReplayOutput output : outputs) {
            if (output.slot() < 0 || output.slot() >= agents.length) {
                throw new IllegalArgumentException(
                        "replay output order slot out of range: " + output.slot());
            }
            agents[output.slot()].offerRecovered(output);
        }
    }

    public int slotCount() {
        return agents.length;
    }

    public int accountSlotCount() {
        return accountSlotCount;
    }

    /** 该 Slot 的 insert 入口队列 Stream（只承载 newOrder）。 */
    public int insertRequestStreamId(int slot) {
        return agents[slot].insertRequestStreamId();
    }

    /** 该 Slot 的 update 入口队列 Stream（承载 freezeAck / cancelOrder）。 */
    public int updateRequestStreamId(int slot) {
        return agents[slot].updateRequestStreamId();
    }

    /** 该 Slot 的委托终态历史流 Stream（history 模块消费）。 */
    public int orderHistoryStreamId(int slot) {
        return agents[slot].orderHistoryStreamId();
    }

    /** 该 Slot 的撮合成交流 Stream（history 模块消费后写入 mf_trade）。 */
    public int tradeHistoryStreamId(int slot) {
        return agents[slot].tradeHistoryStreamId();
    }

    /** 共享行情队列 Stream（marketdata 模块消费）。 */
    public int marketDataStreamId() {
        return marketDataPublication.streamId();
    }

    /** 盘口快照队列 Stream（websocket 模块消费）。 */
    public int orderBookStreamId() {
        return orderBookPublication.streamId();
    }

    /** 委托通知队列 Stream（websocket 模块消费）。 */
    public int orderNotifyStreamId() {
        return orderNotifyPublication.streamId();
    }

    /** 该 Slot 入口队列已处理的消息数（新单 + 撤单 + 回执）。 */
    public long handledCount(int slot) {
        return agents[slot].handled.get();
    }

    /** 该 Slot 收到的新单请求数。 */
    public long newOrderCount(int slot) {
        return agents[slot].newOrders.get();
    }

    /** 该 Slot 当前“支付中”（等待冻结回执）的委托数。 */
    public int pendingFreezeCount(int slot) {
        return agents[slot].pendingFreezeSnapshot;
    }

    public long droppedMessageCount(int slot) {
        return agents[slot].dropped.get();
    }

    /** settle ack 因 WAL 未订阅、Publication 关闭或停机而未发出的计数（best-effort 控制流）。 */
    public long settleAckDroppedCount(int slot) {
        return agents[slot].settleAckDropped.get();
    }

    /** 盘口快照因无订阅者或队列背压被丢弃的次数（不阻塞撮合线程，下一批盘口变化时重发）。 */
    public long orderBookDroppedCount(int slot) {
        return agents[slot].orderBookDropped.get();
    }

    /** 委托通知因 websocket 未订阅或队列背压被丢弃的条数（best-effort，不阻塞撮合线程）。 */
    public long orderNotifyDroppedCount(int slot) {
        return agents[slot].orderNotifyDropped.get();
    }

    /** 委托通知已成功写入委托通知队列的条数。 */
    public long orderNotifySentCount(int slot) {
        return agents[slot].orderNotifySent.get();
    }

    /**
     * 前端用户实时查询当前（非终态）委托列表：按统一过滤条件跨所有 Order Slot 聚合。
     * 指定交易对时只查询该交易对所属的单个 Slot；未指定时查询所有 Slot 并合并。
     */
    public OrderQueryResult queryUserOrders(
            long userId, int symbolId, int statusMask, int offset, int limit) {
        return queryAcrossSlots(userId, symbolId, statusMask, offset, limit, false);
    }

    /**
     * 后台实时查询当前（非终态）委托列表：按统一过滤条件跨所有 Order Slot 聚合。
     * 指定交易对时只查询该交易对所属的单个 Slot；未指定时查询所有 Slot 并合并。
     */
    public OrderQueryResult queryAdminOrders(
            int symbolId, long userId, int statusMask, int offset, int limit) {
        return queryAcrossSlots(userId, symbolId, statusMask, offset, limit, true);
    }

    private OrderQueryResult queryAcrossSlots(
            long userId,
            int symbolId,
            int statusMask,
            int offset,
            int limit,
            boolean adminQuery) {
        int safeOffset = Math.max(0, offset);
        int safeLimit = Math.max(1, Math.min(limit, 200));
        if (symbolId > 0) {
            int slot = SlotRouter.orderSlot(symbolId, agents.length);
            return adminQuery
                    ? agents[slot].service.queryAdminOrders(
                            symbolId, userId, statusMask, safeOffset, safeLimit)
                    : agents[slot].service.queryUserOrders(
                            userId, symbolId, statusMask, safeOffset, safeLimit);
        }
        long needed = (long) safeOffset + safeLimit;
        int perSlotLimit = needed > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) needed;
        int total = 0;
        List<OrderSummary> merged = new ArrayList<>();
        for (SlotAgent agent : agents) {
            OrderQueryResult part = adminQuery
                    ? agent.service.queryAdminOrders(
                            0, userId, statusMask, 0, perSlotLimit)
                    : agent.service.queryUserOrders(
                            userId, 0, statusMask, 0, perSlotLimit);
            total += part.total();
            merged.addAll(part.orders());
        }
        merged.sort(Comparator.comparingLong(OrderSummary::orderId).reversed());
        List<OrderSummary> page;
        if (safeOffset >= merged.size()) {
            page = List.of();
        } else {
            int to = Math.min(merged.size(), safeOffset + safeLimit);
            page = new ArrayList<>(merged.subList(safeOffset, to));
        }
        return new OrderQueryResult(page, total);
    }

    /**
     * 各 Order Slot 的 insert/update 线程累计执行时间（墙钟），按执行任务计。
     *
     * <p>只统计两条固定线程真正运行 {@code processLane} 的时间，包括当前批次入站处理与
     * 历史/委托通知/Freeze/Settle 出站发送，因此也包含下游队列背压时的等待；不包含轮询空闲、
     * 批次 decode 或等待另一条线的时间。两条线互不等待。数值为进程启动以来累计，低开销、
     * 无需开关。</p>
     */
    public String laneTimingJson() {
        StringBuilder lanesJson = new StringBuilder(1024);
        long insertExecutions = 0L;
        long updateExecutions = 0L;
        long insertRecords = 0L;
        long updateRecords = 0L;
        long insertTotalNanos = 0L;
        long updateTotalNanos = 0L;
        long insertMaxNanos = 0L;
        long updateMaxNanos = 0L;
        boolean first = true;
        for (int slot = 0; slot < agents.length; slot++) {
            SlotAgent agent = agents[slot];
            OrderSlotLaneExecutor.LaneTimingSnapshot insert = agent.lanes.insertTiming();
            OrderSlotLaneExecutor.LaneTimingSnapshot update = agent.lanes.updateTiming();
            long insertRecordsForSlot = agent.insertLane.records.get();
            long updateRecordsForSlot = agent.updateLane.records.get();
            if (!first) {
                lanesJson.append(',');
            }
            first = false;
            appendLaneJson(lanesJson, slot, "insert", insert, insertRecordsForSlot);
            lanesJson.append(',');
            appendLaneJson(lanesJson, slot, "update", update, updateRecordsForSlot);
            insertExecutions += insert.executions();
            updateExecutions += update.executions();
            insertRecords += insertRecordsForSlot;
            updateRecords += updateRecordsForSlot;
            insertTotalNanos += insert.totalNanos();
            updateTotalNanos += update.totalNanos();
            insertMaxNanos = Math.max(insertMaxNanos, insert.maxNanos());
            updateMaxNanos = Math.max(updateMaxNanos, update.maxNanos());
        }
        StringBuilder json = new StringBuilder(lanesJson.length() + 512);
        json.append("{\"timestamp\":\"").append(Instant.now()).append("\"")
                .append(",\"scope\":\"lane task wall time including current batch processing and outbound offers/backpressure wait; excludes polling idle, batch decode and the other lane\"")
                .append(",\"unit\":\"milliseconds\"")
                .append(",\"lanes\":[").append(lanesJson).append("]")
                .append(",\"summary\":{");
        appendSummaryLaneJson(
                json, "insert", insertExecutions, insertRecords, insertTotalNanos, insertMaxNanos);
        json.append(',');
        appendSummaryLaneJson(
                json, "update", updateExecutions, updateRecords, updateTotalNanos, updateMaxNanos);
        json.append("}}");
        return json.toString();
    }

    /**
     * 四条主链流程中 Order 两条流程的逐消息处理耗时（按 Slot、按流程汇总）。
     *
     * <p>计时从已解码入口消息分派开始到对应 {@code OrderService} 方法返回；入口消息对象
     * 已在批次信封解码（{@link OrderSlotBatchCodec#decodeMessages(byte[])}）时一次性解出，
     * 逐条处理不再调用 {@link OrderIngressCodec#decode(byte[])}。不含线程轮询空闲、批次信封
     * 与消息对象解码，也不含本批结束后的历史/冻结/结算批量发送与背压等待。
     * 每条消息的计时先累加到所属执行线程的本地 {@link FlowTiming.Batch}，每批结束
     * 一次性刷入跨线程累计值，因此热路径仅多两次 {@link System#nanoTime()} 和本地
     * long 运算。</p>
     */
    public String flowTimingJson() {
        long elapsedNanos = Math.max(1L, System.nanoTime() - startedNanos);
        StringBuilder flowsJson = new StringBuilder(2048);
        StringBuilder threadsJson = new StringBuilder(1024);
        long newOrderCount = 0L;
        long newOrderTotalNanos = 0L;
        long newOrderMaxNanos = 0L;
        long freezeAckCount = 0L;
        long freezeAckTotalNanos = 0L;
        long freezeAckMaxNanos = 0L;
        long cancelCount = 0L;
        long cancelTotalNanos = 0L;
        long cancelMaxNanos = 0L;
        long insertRecords = 0L;
        long updateRecords = 0L;
        long insertLoopBusyNanos = 0L;
        long insertLoopIdleNanos = 0L;
        long updateLoopBusyNanos = 0L;
        long updateLoopIdleNanos = 0L;
        long insertTaskNanos = 0L;
        long updateTaskNanos = 0L;
        int insertActiveSlots = 0;
        int updateActiveSlots = 0;
        boolean first = true;
        boolean firstThread = true;
        for (int slot = 0; slot < agents.length; slot++) {
            SlotAgent agent = agents[slot];
            FlowTiming.Snapshot newOrder = agent.newOrderTiming.snapshot();
            FlowTiming.Snapshot freezeAck = agent.freezeAckTiming.snapshot();
            FlowTiming.Snapshot cancel = agent.cancelTiming.snapshot();
            if (!first) {
                flowsJson.append(',');
            }
            first = false;
            appendFlowJson(flowsJson, "order.insert.newOrder", slot, newOrder);
            flowsJson.append(',');
            appendFlowJson(flowsJson, "order.update.freezeAck", slot, freezeAck);
            flowsJson.append(',');
            appendFlowJson(flowsJson, "order.update.cancel", slot, cancel);
            newOrderCount += newOrder.count();
            newOrderTotalNanos += newOrder.totalNanos();
            newOrderMaxNanos = Math.max(newOrderMaxNanos, newOrder.maxNanos());
            freezeAckCount += freezeAck.count();
            freezeAckTotalNanos += freezeAck.totalNanos();
            freezeAckMaxNanos = Math.max(freezeAckMaxNanos, freezeAck.maxNanos());
            cancelCount += cancel.count();
            cancelTotalNanos += cancel.totalNanos();
            cancelMaxNanos = Math.max(cancelMaxNanos, cancel.maxNanos());

            var insertLane = agent.insertLane;
            var updateLane = agent.updateLane;
            long slotInsertRecords = insertLane.records.get();
            long slotUpdateRecords = updateLane.records.get();
            long slotInsertBusy = insertLane.loopBusyNanos.sum();
            long slotInsertIdle = insertLane.loopIdleNanos.sum();
            long slotUpdateBusy = updateLane.loopBusyNanos.sum();
            long slotUpdateIdle = updateLane.loopIdleNanos.sum();
            insertRecords += slotInsertRecords;
            updateRecords += slotUpdateRecords;
            insertLoopBusyNanos += slotInsertBusy;
            insertLoopIdleNanos += slotInsertIdle;
            updateLoopBusyNanos += slotUpdateBusy;
            updateLoopIdleNanos += slotUpdateIdle;
            if (slotInsertRecords > 0L) {
                insertActiveSlots++;
            }
            if (slotUpdateRecords > 0L) {
                updateActiveSlots++;
            }
            insertTaskNanos += agent.lanes.insertTiming().totalNanos();
            updateTaskNanos += agent.lanes.updateTiming().totalNanos();
            if (!firstThread) {
                threadsJson.append(',');
            }
            firstThread = false;
            appendThreadJson(threadsJson, slot, "insert",
                    insertLane.loopPollCalls.sum(), insertLane.loopPollFragments.sum(),
                    slotInsertRecords, slotInsertBusy, slotInsertIdle, elapsedNanos);
            threadsJson.append(',');
            appendThreadJson(threadsJson, slot, "update",
                    updateLane.loopPollCalls.sum(), updateLane.loopPollFragments.sum(),
                    slotUpdateRecords, slotUpdateBusy, slotUpdateIdle, elapsedNanos);
        }
        StringBuilder json = new StringBuilder(
                flowsJson.length() + threadsJson.length() + 1792);
        json.append("{\"timestamp\":\"").append(Instant.now()).append("\"")
                .append(",\"service\":\"order\"")
                .append(",\"elapsedMs\":").append(millis(elapsedNanos))
                .append(",\"scope\":\"per-message handler wall time: service handler; ingress messages are decoded once in batch envelope decode; excludes queue poll idle, batch envelope/message decode and batch-end outbound offers/backpressure wait; coarse lanes cover full fixed-thread poll/busy+idle wall time\"")
                .append(",\"unit\":\"milliseconds\"")
                .append(",\"flows\":[").append(flowsJson).append("]")
                .append(",\"summary\":[");
        appendFlowSummaryJson(json, "order.insert.newOrder",
                newOrderCount, newOrderTotalNanos, newOrderMaxNanos);
        json.append(',');
        appendFlowSummaryJson(json, "order.update.freezeAck",
                freezeAckCount, freezeAckTotalNanos, freezeAckMaxNanos);
        json.append(',');
        appendFlowSummaryJson(json, "order.update.cancel",
                cancelCount, cancelTotalNanos, cancelMaxNanos);
        json.append("],\"coarse\":[");
        appendCoarseFlowJson(json, "order.insert", insertActiveSlots, insertRecords,
                insertLoopBusyNanos, insertLoopIdleNanos, elapsedNanos, insertTaskNanos);
        json.append(',');
        appendCoarseFlowJson(json, "order.update", updateActiveSlots, updateRecords,
                updateLoopBusyNanos, updateLoopIdleNanos, elapsedNanos, updateTaskNanos);
        json.append("],\"threads\":[").append(threadsJson).append("]")
                .append('}');
        return json.toString();
    }

    /** 一条 Order lane 固定线程的整轮 poll 循环粗粒度耗时。 */
    private static void appendThreadJson(
            StringBuilder json, int slot, String lane,
            long pollCalls, long pollFragments, long records,
            long busyNanos, long idleNanos, long elapsedNanos) {
        double busyPct = elapsedNanos <= 0L ? 0.0 : (double) busyNanos / elapsedNanos;
        json.append("{\"slot\":").append(slot)
                .append(",\"lane\":\"").append(lane).append('"')
                .append(",\"thread\":\"order-slot-").append(slot).append('-').append(lane).append('"')
                .append(",\"pollCalls\":").append(pollCalls)
                .append(",\"pollFragments\":").append(pollFragments)
                .append(",\"records\":").append(records)
                .append(",\"busyMs\":").append(millis(busyNanos))
                .append(",\"idleMs\":").append(millis(idleNanos))
                .append(",\"busyPct\":").append(String.format(Locale.ROOT, "%.4f", busyPct))
                .append('}');
    }

    /** 一个大颗粒流程的汇总：busy 为固定线程整轮 poll 处理时间，taskMs 为 lane 批次任务时间。 */
    private static void appendCoarseFlowJson(
            StringBuilder json, String flow, int threads, long count,
            long busyNanos, long idleNanos, long elapsedNanos, long taskNanos) {
        double elapsedSeconds = elapsedNanos / 1_000_000_000.0;
        double avgUs = count == 0L ? 0.0 : busyNanos / 1_000.0 / count;
        double eventsPerSec = elapsedSeconds <= 0.0 ? 0.0 : count / elapsedSeconds;
        double capacity = threads <= 0 || avgUs <= 0.0
                ? 0.0
                : threads * 1_000_000.0 / avgUs;
        double busyPct = threads <= 0 || elapsedNanos <= 0L
                ? 0.0
                : (double) busyNanos / (double) elapsedNanos / threads;
        json.append("{\"flow\":\"").append(flow).append('"')
                .append(",\"threads\":").append(threads)
                .append(",\"count\":").append(count)
                .append(",\"totalMs\":").append(millis(busyNanos))
                .append(",\"avgUs\":").append(String.format(Locale.ROOT, "%.3f", avgUs))
                .append(",\"eventsPerSec\":")
                .append(String.format(Locale.ROOT, "%.3f", eventsPerSec))
                .append(",\"capacityEventsPerSec\":")
                .append(String.format(Locale.ROOT, "%.3f", capacity))
                .append(",\"busyPct\":")
                .append(String.format(Locale.ROOT, "%.4f", busyPct))
                .append(",\"idleMs\":").append(millis(idleNanos))
                .append(",\"taskMs\":").append(millis(taskNanos))
                .append(",\"taskAvgUs\":").append(microsAverage(taskNanos, count))
                .append('}');
    }

    private static void appendFlowJson(
            StringBuilder json, String flow, int slot, FlowTiming.Snapshot timing) {
        json.append("{\"flow\":\"").append(flow).append('"')
                .append(",\"slot\":").append(slot)
                .append(",\"count\":").append(timing.count())
                .append(",\"totalMs\":").append(millis(timing.totalNanos()))
                .append(",\"avgUs\":").append(microsAverage(timing.totalNanos(), timing.count()))
                .append(",\"maxMs\":").append(millis(timing.maxNanos()))
                .append('}');
    }

    private static void appendFlowSummaryJson(
            StringBuilder json, String flow, long count, long totalNanos, long maxNanos) {
        json.append("{\"flow\":\"").append(flow).append('"')
                .append(",\"count\":").append(count)
                .append(",\"totalMs\":").append(millis(totalNanos))
                .append(",\"avgUs\":").append(microsAverage(totalNanos, count))
                .append(",\"maxMs\":").append(millis(maxNanos))
                .append('}');
    }

    private static String microsAverage(long nanos, long count) {
        return count == 0L
                ? "0.000"
                : String.format(Locale.ROOT, "%.3f", nanos / 1_000.0 / count);
    }

    private static void appendLaneJson(
            StringBuilder json, int slot, String lane,
            OrderSlotLaneExecutor.LaneTimingSnapshot timing, long records) {
        json.append("{\"slot\":").append(slot)
                .append(",\"lane\":\"").append(lane).append('"')
                .append(",\"executions\":").append(timing.executions())
                .append(",\"records\":").append(records)
                .append(",\"totalMs\":").append(millis(timing.totalNanos()))
                .append(",\"avgMs\":").append(millisAverage(timing.totalNanos(), timing.executions()))
                .append(",\"maxMs\":").append(millis(timing.maxNanos()))
                .append('}');
    }

    private static void appendSummaryLaneJson(
            StringBuilder json, String lane, long executions, long records,
            long totalNanos, long maxNanos) {
        json.append('"').append(lane).append("\":{\"executions\":").append(executions)
                .append(",\"records\":").append(records)
                .append(",\"totalMs\":").append(millis(totalNanos))
                .append(",\"avgMs\":").append(millisAverage(totalNanos, executions))
                .append(",\"maxMs\":").append(millis(maxNanos))
                .append('}');
    }

    private static String millis(long nanos) {
        return String.format(Locale.ROOT, "%.6f", nanos / 1_000_000.0);
    }

    private static String millisAverage(long nanos, long count) {
        return count == 0L ? "0.000000" : millis(nanos / count);
    }

    private static void closeAll(Object[] resources) {
        for (Object resource : resources) {
            if (resource == null) {
                continue;
            }
            try {
                if (resource instanceof Subscription subscription) {
                    subscription.close();
                } else if (resource instanceof Publication publication) {
                    publication.close();
                }
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
    }

    @Override
    public void close() {
        for (SlotAgent agent : agents) {
            if (agent != null) {
                agent.close();
            }
        }
        closeAll(new Object[] {
                accountFreezeWalPublication, accountSettleWalPublication,
                settleAckPublication,
                marketDataPublication, orderBookPublication, orderNotifyPublication});
        if (ownedAeron != null) {
            ownedAeron.close();
        }
    }

    /** 一个 Order Slot：insert/update 各自轮询独立入口队列并执行的固定线程。 */
    private static final class SlotAgent
            implements AsyncAccountPort, HistorySink, OrderHistorySink,
            TradeHistorySink, OrderNotificationSink {

        /** 出站 Account 命令/历史等批量记录按全流程统一每批记录数切批；与入站执行节奏无关。 */
        private static final int OUTBOUND_BATCH_RECORDS =
                com.exchange.common.rpc.BatchLimits.BATCH_MAX_RECORDS;

        /**
         * SettleFill 对象池预建容量：入站批 ≤1000 条 freezeAck，每笔成交 2 条 settleFill
         * （买方腿/卖方腿），实测约 2,000 条/批；单笔 taker 可扫多档，池满自动扩容。
         */
        private static final int SETTLE_FILL_POOL_CAPACITY = 4 * OrderSlotBatchCodec.MAX_RECORDS;
        /** Freeze 池预建容量：入站批 ≤1000 条消息、每条最多产出 1 条 Freeze，池满自动扩容。 */
        private static final int FREEZE_POOL_CAPACITY = OrderSlotBatchCodec.MAX_RECORDS;

        /** SettleFill 复用池（非线程安全；每条 lane 的 {@link LaneBuffers} 独占一个）。 */
        private static final class SettleFillPool {
            private AccountCommandCodec.SettleFill[] records;
            private int used;

            SettleFillPool(int capacity) {
                records = new AccountCommandCodec.SettleFill[capacity];
                for (int i = 0; i < capacity; i++) {
                    records[i] = new AccountCommandCodec.SettleFill();
                }
            }

            AccountCommandCodec.SettleFill acquire() {
                if (used == records.length) {
                    records = java.util.Arrays.copyOf(records, records.length * 2);
                }
                AccountCommandCodec.SettleFill fill = records[used];
                if (fill == null) {
                    fill = new AccountCommandCodec.SettleFill();
                    records[used] = fill;
                }
                used++;
                return fill;
            }

            void reset() {
                used = 0;
            }
        }

        /**
         * Freeze 复用池（非线程安全；每条 lane 的 {@link LaneBuffers} 独占一个）。
         * insert lane 入站批 ≤{@value OrderSlotBatchCodec#MAX_RECORDS} 条，每条消息最多产出
         * 一条 Freeze；预建容量取 {@value #FREEZE_POOL_CAPACITY}，池满自动扩容。
         */
        private static final class FreezePool {
            private AccountCommandCodec.Freeze[] records;
            private int used;

            FreezePool(int capacity) {
                records = new AccountCommandCodec.Freeze[capacity];
                for (int i = 0; i < capacity; i++) {
                    records[i] = new AccountCommandCodec.Freeze();
                }
            }

            AccountCommandCodec.Freeze acquire() {
                if (used == records.length) {
                    records = java.util.Arrays.copyOf(records, records.length * 2);
                }
                AccountCommandCodec.Freeze freeze = records[used];
                if (freeze == null) {
                    freeze = new AccountCommandCodec.Freeze();
                    records[used] = freeze;
                }
                used++;
                return freeze;
            }

            void reset() {
                used = 0;
            }
        }

        /** 单 lane 通知批次：原始 long 键开放寻址索引 + 插入序紧凑数组 + 池化记录实例。 */
        private static final class NotificationBatch {
            private static final int INITIAL_TABLE_CAPACITY = 2048;

            private OrderNotificationRecord[] records = new OrderNotificationRecord[1024];
            private long[] tableKeys = new long[INITIAL_TABLE_CAPACITY];
            private int[] tableSlots = new int[INITIAL_TABLE_CAPACITY];
            private int[] tableGenerations = new int[INITIAL_TABLE_CAPACITY];
            private int generation = 1;
            private int size;

            boolean isEmpty() {
                return size == 0;
            }

            int size() {
                return size;
            }

            OrderNotificationRecord[] records() {
                return records;
            }

            OrderNotificationRecord get(long orderId) {
                if (size == 0) {
                    return null;
                }
                long[] keys = tableKeys;
                int[] generations = tableGenerations;
                int mask = keys.length - 1;
                int slot = hash(orderId) & mask;
                while (generations[slot] == generation) {
                    if (keys[slot] == orderId) {
                        return records[tableSlots[slot]];
                    }
                    slot = (slot + 1) & mask;
                }
                return null;
            }

            OrderNotificationRecord add(long orderId) {
                if (size == records.length) {
                    records = Arrays.copyOf(records, records.length << 1);
                }
                ensureTableCapacity(size + 1);
                long[] keys = tableKeys;
                int mask = keys.length - 1;
                int slot = hash(orderId) & mask;
                while (tableGenerations[slot] == generation) {
                    if (keys[slot] == orderId) {
                        return records[tableSlots[slot]];
                    }
                    slot = (slot + 1) & mask;
                }
                int index = size++;
                OrderNotificationRecord record = records[index];
                if (record == null) {
                    record = new OrderNotificationRecord();
                    records[index] = record;
                }
                keys[slot] = orderId;
                tableSlots[slot] = index;
                tableGenerations[slot] = generation;
                return record;
            }

            void clear() {
                size = 0;
                if (++generation == 0) {
                    Arrays.fill(tableGenerations, 0);
                    generation = 1;
                }
            }

            private void ensureTableCapacity(int needed) {
                if (needed * 2 <= tableKeys.length) {
                    return;
                }
                int newCapacity = tableKeys.length << 1;
                long[] keys = new long[newCapacity];
                int[] slots = new int[newCapacity];
                int[] generations = new int[newCapacity];
                int mask = newCapacity - 1;
                for (int i = 0; i < size; i++) {
                    long key = records[i].orderId();
                    int slot = hash(key) & mask;
                    while (generations[slot] == generation) {
                        slot = (slot + 1) & mask;
                    }
                    keys[slot] = key;
                    slots[slot] = i;
                    generations[slot] = generation;
                }
                tableKeys = keys;
                tableSlots = slots;
                tableGenerations = generations;
            }

            private static int hash(long key) {
                long h = key * 0x9E3779B97F4A7C15L;
                return (int) (h ^ (h >>> 32));
            }
        }

        /** 一条执行线程在当前入站批次内的独立出站缓冲，避免两条线并发写同一列表/发送缓冲。 */
        private final class LaneBuffers implements OrderLaneContext {
            final String name;
            final HistoryBatchBuffer historyBatch;
            /**
             * 本线程当前批次产出的 Account 命令，按回调产出顺序收集：insert 线只有 Freeze
             * （发 3100）；update 线混合 Release 与 SettleFill（合并为一个有序批次发 3101）。
             */
            final List<AccountCommandCodec.Command> accountCommands =
                    new ArrayList<>(OUTBOUND_BATCH_RECORDS);
            /** SettleFill 复用池（本批 encode/offer 完成、accountCommands 清空后整批归还）。 */
            final SettleFillPool settleFillPool =
                    new SettleFillPool(SETTLE_FILL_POOL_CAPACITY);
            /** insert 线 Freeze 复用池（本批 encode/offer 完成、accountCommands 清空后整批归还）。 */
            final FreezePool freezePool = new FreezePool(FREEZE_POOL_CAPACITY);
            /**
             * 入站批次 payload 复用缓冲（单 lane 线程独占，按最大批次长度按需扩容）：
             * 复用缓冲直接解码，避免每批 new byte[length] 的整包拷贝分配。
             */
            static final int INBOUND_PAYLOAD_INITIAL_CAPACITY = 128 * 1024;
            byte[] inboundPayload = new byte[INBOUND_PAYLOAD_INITIAL_CAPACITY];
            /**
             * 历史记录对象池预建容量：入站批 ≤1000 命令，实测每批约 1,500 条成交 / 930 条终态
             * （单笔 taker 可扫多档 maker，最坏可超过 2×）；池满时自动扩容。
             */
            static final int HISTORY_RECORD_POOL_CAPACITY = 2 * OrderHistoryBatchCodec.MAX_RECORDS;
            /** 本线程当前批次完结的委托终态历史，批次结束后发 order-slot-N-history-aeron。 */
            final List<OrderHistoryRecord> orderHistory =
                    new ArrayList<>(HISTORY_RECORD_POOL_CAPACITY);
            /** 本线程当前批次产生的撮合成交记录，批次结束后发 order-slot-N-trade-aeron。 */
            final List<TradeHistoryRecord> tradeHistory =
                    new ArrayList<>(HISTORY_RECORD_POOL_CAPACITY);
            final OrderHistoryRecordPool orderHistoryPool =
                    new OrderHistoryRecordPool(HISTORY_RECORD_POOL_CAPACITY);
            final TradeHistoryRecordPool tradeHistoryPool =
                    new TradeHistoryRecordPool(HISTORY_RECORD_POOL_CAPACITY);
            /**
             * 本线程当前批次的委托通知结果集：按 orderId 原值索引的紧凑数组 + 池化复用记录，
             * 无 LinkedHashMap 节点/Long 装箱/逐单对象分配；freezeAck 成功/失败写入一条可变
             * 通知消息，同批 taker/maker 成交取出复用并累加成交量/金额、更新状态；批次结束
             * 直接按数组顺序编码发送。
             */
            final NotificationBatch notifications = new NotificationBatch();
            /** 通知批次复用编码缓冲区（按含 clientOrderId 的单帧最大信封长度），编码后直接 offer。 */
            final byte[] notifyEncodeBytes =
                    new byte[OrderNotificationBatchCodec.MAX_ENVELOPE_LENGTH];
            final UnsafeBuffer notifyEncodeBuffer = new UnsafeBuffer(notifyEncodeBytes);
            /**
             * 出站批次复用编码缓冲区：account/orderHistory/tradeHistory 直接编码到此
             * 再 offer（与 notify 复用缓冲同模式），128 KiB 起步按需扩容，不产生每批 byte[]。
             */
            static final int OUTBOUND_ENCODE_INITIAL_CAPACITY = 131_072;
            byte[] outboundEncodeBytes = new byte[OUTBOUND_ENCODE_INITIAL_CAPACITY];
            UnsafeBuffer outboundEncodeBuffer = new UnsafeBuffer(outboundEncodeBytes);
            final AtomicLong records = new AtomicLong();
            final LongAdder loopBusyNanos = new LongAdder();
            final LongAdder loopIdleNanos = new LongAdder();
            final LongAdder loopPollCalls = new LongAdder();
            final LongAdder loopPollFragments = new LongAdder();
            final FlowTiming.Batch newOrderTiming = new FlowTiming.Batch();
            final FlowTiming.Batch freezeAckTiming = new FlowTiming.Batch();
            final FlowTiming.Batch cancelTiming = new FlowTiming.Batch();
            UnsafeBuffer sendBuffer = new UnsafeBuffer(new byte[2_048]);

            LaneBuffers(String name, HistorySink history) {
                this.name = name;
                this.historyBatch = new HistoryBatchBuffer(history);
            }
        }

        private final int slot;
        private final Subscription insertSubscription;
        private final Subscription updateSubscription;
        private final Publication orderHistoryPublication;
        private final Publication tradeHistoryPublication;
        private final Publication accountFreezeWalPublication;
        private final Publication accountSettleWalPublication;
        private final Publication settleAckPublication;
        private final Publication marketDataPublication;
        private final Publication orderBookPublication;
        private final Publication orderNotifyPublication;
        private final int orderBookDepth;
        /** 每个交易对最近一次发布的盘口版本号；只由 update 线程读写。 */
        private final Map<Integer, Long> publishedBookVersions = new HashMap<>();
        private final HistorySink historySink;
        private final LaneBuffers insertLane;
        private final LaneBuffers updateLane;
        private final OrderSlotLaneExecutor lanes;
        private final OrderServiceImpl service;
        /**
         * 非 null 时处于启动回放：所有出站消息写入本地集合，不直接写 Aeron。
         * 回放只允许在消费者启动前由恢复线程串行调用，故用普通字段避免每次 offer 查 ThreadLocal。
         */
        private volatile Consumer<AeronReplayOutput> replayOutputs;
        private volatile boolean running = true;

        final AtomicLong handled = new AtomicLong();
        final AtomicLong newOrders = new AtomicLong();
        final AtomicLong cancels = new AtomicLong();
        final AtomicLong freezeAcks = new AtomicLong();
        final AtomicLong dropped = new AtomicLong();
        final AtomicLong orderBookDropped = new AtomicLong();
        final AtomicLong orderNotifyDropped = new AtomicLong();
        final AtomicLong orderNotifySent = new AtomicLong();
        final AtomicLong settleAckDropped = new AtomicLong();
        final AtomicLong decodeErrors = new AtomicLong();
        final FlowTiming newOrderTiming = new FlowTiming();
        final FlowTiming freezeAckTiming = new FlowTiming();
        final FlowTiming cancelTiming = new FlowTiming();
        volatile int pendingFreezeSnapshot;

        SlotAgent(
                int slot,
                Subscription insertSubscription,
                Subscription updateSubscription,
                Publication orderHistoryPublication,
                Publication tradeHistoryPublication,
                Publication accountFreezeWalPublication,
                Publication accountSettleWalPublication,
                Publication settleAckPublication,
                Publication marketDataPublication,
                Publication orderBookPublication,
                Publication orderNotifyPublication,
                int orderBookDepth,
                Map<Integer, OrderService.EngineSpec> engineSpecs,
                HistorySink history) {
            this.slot = slot;
            this.insertSubscription = insertSubscription;
            this.updateSubscription = updateSubscription;
            this.orderHistoryPublication = orderHistoryPublication;
            this.tradeHistoryPublication = tradeHistoryPublication;
            this.accountFreezeWalPublication = accountFreezeWalPublication;
            this.accountSettleWalPublication = accountSettleWalPublication;
            this.settleAckPublication = settleAckPublication;
            this.marketDataPublication = marketDataPublication;
            this.orderBookPublication = orderBookPublication;
            this.orderNotifyPublication = orderNotifyPublication;
            this.orderBookDepth = orderBookDepth;
            this.historySink = history == null ? HistorySink.NOOP : history;
            this.insertLane = new LaneBuffers("insert", historySink);
            this.updateLane = new LaneBuffers("update", historySink);
            this.lanes = new OrderSlotLaneExecutor(slot);
            this.service = new OrderServiceImpl(
                    this, engineSpecs, this, this, this, this);
        }

        void start() {
            lanes.start(
                    () -> runLane(insertSubscription, OrderSlotBatchCodec.Lane.INSERT, insertLane),
                    () -> runLane(updateSubscription, OrderSlotBatchCodec.Lane.UPDATE, updateLane));
        }

        void restoreGenesis() {
            service.restoreBackupState(new OrderBackupState(List.of(), List.of()));
        }

        void restoreBackup(BackupRecord record, String backupJson) {
            if (record.module() != BackupModule.ORDER || record.slot() != slot) {
                throw new IllegalArgumentException(
                        "order replay backup target mismatch: expected=ORDER/" + slot
                                + " actual=" + record.module().code() + "/" + record.slot());
            }
            new OrderBackupCodec(service).decodeAndRestore(backupJson, record);
        }

        /**
         * 以正式业务路径回放一个 WAL 批次，但把所有 Aeron 出站写入调用改成本地暂存。
         * 必须在启动 insert/update 线程之前调用，且不得与正常消费并发。
         */
        void replay(WalBatchRecord batch, Consumer<AeronReplayOutput> outputs) {
            if (batch.slotSource() != slot) {
                throw new IllegalArgumentException(
                        "order replay batch slot mismatch: expected=" + slot
                                + " actual=" + batch.slotSource());
            }
            OrderSlotBatchCodec.Lane lane = switch (batch.typeSource()) {
                case ORDER_INSERT -> OrderSlotBatchCodec.Lane.INSERT;
                case ORDER_UPDATE -> OrderSlotBatchCodec.Lane.UPDATE;
                default -> throw new IllegalArgumentException(
                        "unsupported order WAL replay type: " + batch.typeSource());
            };
            List<OrderIngressCodec.Message> messages = new ArrayList<>(batch.recordCount());
            for (byte[] payload : batch.records()) {
                messages.add(OrderIngressCodec.decode(payload));
            }
            OrderSlotBatchCodec.DecodedBatch decoded =
                    new OrderSlotBatchCodec.DecodedBatch(slot, lane, batch.sequence(), messages);
            LaneBuffers laneBuffers = lane == OrderSlotBatchCodec.Lane.INSERT
                    ? insertLane : updateLane;
            if (replayOutputs != null) {
                throw new IllegalStateException("nested order replay is not supported");
            }
            replayOutputs = outputs;
            try {
                processLane(laneBuffers, decoded);
            } finally {
                replayOutputs = null;
            }
        }

        /** 丢弃消费者启动前已进入入口 Aeron 订阅的全部旧消息。 */
        void clearIngressQueues() {
            drainSubscription(insertSubscription);
            drainSubscription(updateSubscription);
        }

        private static void drainSubscription(Subscription subscription) {
            long deadline = System.nanoTime() + 5_000_000_000L;
            while (subscription.imageCount() == 0 && System.nanoTime() < deadline) {
                LockSupport.parkNanos(1_000_000L);
            }
            if (subscription.imageCount() == 0) {
                throw new IllegalStateException(
                        "order ingress subscription has no image before restart clear: stream="
                                + subscription.streamId());
            }
            FragmentHandler discard = (buffer, offset, length, header) -> {
            };
            while (subscription.poll(discard, 4_096) > 0) {
                // WAL 重启申请已经关闭上游，现有队列内容有限；排空到当前 image 的已发布位置。
            }
        }

        /** WAL 已重新开放后，把一条暂存输出写回它原来的 Aeron 队列。 */
        void offerRecovered(AeronReplayOutput output) {
            byte[] payload = RestartReplayControlRecords.watermarkNeutral(output.payload());
            UnsafeBuffer buffer = new UnsafeBuffer(payload);
            long result = output.publication().offer(buffer, 0, payload.length);
            if (output.bestEffort()) {
                if (result < 0L) {
                    orderBookDropped.incrementAndGet();
                }
                return;
            }
            while (result < 0L) {
                if (result == Publication.CLOSED) {
                    dropped.incrementAndGet();
                    throw new IllegalStateException(
                            "replay output publication closed: stream="
                                    + output.publication().streamId());
                }
                LockSupport.parkNanos(100_000L);
                result = output.publication().offer(buffer, 0, payload.length);
            }
        }

        int insertRequestStreamId() {
            return insertSubscription.streamId();
        }

        int updateRequestStreamId() {
            return updateSubscription.streamId();
        }

        int orderHistoryStreamId() {
            return orderHistoryPublication.streamId();
        }

        int tradeHistoryStreamId() {
            return tradeHistoryPublication.streamId();
        }

        /** 固定线程的独立入口循环：只 poll 本 lane 的队列，不等待另一条 lane。 */
        private void runLane(
                Subscription subscription,
                OrderSlotBatchCodec.Lane lane,
                LaneBuffers laneBuffers) {
            IdleStrategy idle = AeronIdleStrategies.create();
            FragmentHandler handler = (buffer, offset, length, header) -> {
                if (length <= 0 || !running) {
                    return;
                }
                byte[] payload = laneBuffers.inboundPayload;
                if (payload.length < length) {
                    payload = new byte[length];
                    laneBuffers.inboundPayload = payload;
                }
                OrderSlotBatchCodec.DecodedBatch batch;
                try {
                    buffer.getBytes(offset, payload, 0, length);
                } catch (RuntimeException e) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.ERROR, "order slot {0}: failed to copy order slot batch", slot, e);
                    return;
                }
                try {
                    batch = OrderSlotBatchCodec.decodeMessagesForSlot(payload, 0, length);
                } catch (RuntimeException e) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.ERROR, "order slot {0}: failed to decode order slot batch", slot, e);
                    return;
                }
                if (batch.slot() != slot) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.WARNING,
                            "order slot {0}: batch slot mismatch {1}",
                            slot, batch.slot());
                    return;
                }
                if (batch.lane() != lane) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.WARNING,
                            "order slot {0}: batch lane mismatch: expected={1} actual={2}",
                            slot, lane, batch.lane());
                    return;
                }
                processBatch(lane, laneBuffers, batch);
            };
            // 一个批量信封可能超过 Aeron maxPayloadLength 被拆成多个 fragment，
            // 必须经 FragmentAssembler 重组为完整消息后再交给 handler。
            FragmentAssembler assembler = new FragmentAssembler(handler);
            while (running) {
                long busyStart = System.nanoTime();
                int fragments = subscription.poll(assembler, 256);
                pendingFreezeSnapshot = service.pendingFreezeCount();
                long busyEnd = System.nanoTime();
                laneBuffers.loopBusyNanos.add(Math.max(0L, busyEnd - busyStart));
                laneBuffers.loopPollCalls.increment();
                laneBuffers.loopPollFragments.add(fragments);
                long idleStart = System.nanoTime();
                idle.idle(fragments);
                laneBuffers.loopIdleNanos.add(Math.max(0L, System.nanoTime() - idleStart));
            }
        }

        /** 在本 lane 的固定线程上执行 WAL 已经分类好的单列表批次，并记录整批耗时。 */
        private void processBatch(
                OrderSlotBatchCodec.Lane lane,
                LaneBuffers laneBuffers,
                OrderSlotBatchCodec.DecodedBatch batch) {
            try {
                if (lane == OrderSlotBatchCodec.Lane.INSERT) {
                    lanes.runInsertBatch(() -> processLane(laneBuffers, batch));
                } else {
                    lanes.runUpdateBatch(() -> processLane(laneBuffers, batch));
                }
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.ERROR,
                        "order slot {0}: failed to execute {1} lane batch",
                        slot, lane, e);
            }
        }

        private void processLane(
                LaneBuffers lane, OrderSlotBatchCodec.DecodedBatch batch) {
            lane.records.addAndGet(batch.recordCount());
            try {
                for (OrderIngressCodec.Message message : batch.messages()) {
                    processMessage(lane, message);
                }
            } finally {
                flushFlowTimings(lane);
                finishLane(lane, batch);
            }
        }

        /** 本批消息的流程耗时先写线程本地累计器，收批后一次性发布。 */
        private void flushFlowTimings(LaneBuffers lane) {
            lane.newOrderTiming.flushTo(newOrderTiming);
            lane.freezeAckTiming.flushTo(freezeAckTiming);
            lane.cancelTiming.flushTo(cancelTiming);
        }

        /** 两条线各自把本批次的历史事件和 freeze/settle 账单推送到对应队列。 */
        private void finishLane(LaneBuffers lane, OrderSlotBatchCodec.DecodedBatch batch) {
            try {
                // 委托通知优先于历史/行情等下游队列发送：延迟口径只关心用户收到状态通知的这段时间，
                // 下发等待或历史/持久化下游背压不能排在下单通知前面。
                offerOrderNotifications(lane);
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.ERROR,
                        "order slot {0} {1}: failed to offer order notification batch",
                        slot, lane.name, e);
            }
            try {
                flushHistoryBatch(lane);
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.ERROR,
                        "order slot {0} {1}: failed to submit history batch",
                        slot, lane.name, e);
            }
            try {
                offerAccountBatches(lane, batch);
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.ERROR,
                        "order slot {0} {1}: failed to offer Account command batches",
                        slot, lane.name, e);
            }
            if (batch.lane() == OrderSlotBatchCodec.Lane.UPDATE) {
                // 每个 update 入站批次都返回一条 settle 批次记录（无论本批是否产生结算命令），
                // WAL 据此按消费消息数回补 settle 水位；结算消息为空时只是不发送结算命令批次。
                try {
                    offerSettleBatchRecord(lane, batch);
                } catch (RuntimeException e) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.ERROR,
                            "order slot {0} {1}: failed to offer settle batch record",
                            slot, lane.name, e);
                }
                try {
                    offerSettleAckBatchRecord(lane, batch);
                } catch (RuntimeException e) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.ERROR,
                            "order slot {0} {1}: failed to offer settle ack record",
                            slot, lane.name, e);
                }
            } else {
                // 每个 insert 入站批次都返回一条 freeze 批次记录（无论本批是否产生冻结命令，
                // 例如全部校验/冻结前被拒），WAL 据此按消费消息数回补 freeze 水位。
                try {
                    offerFreezeBatchRecord(lane, batch);
                } catch (RuntimeException e) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.ERROR,
                            "order slot {0} {1}: failed to offer freeze batch record",
                            slot, lane.name, e);
                }
            }
            try {
                offerOrderHistoryBatches(lane);
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.ERROR,
                        "order slot {0} {1}: failed to offer order history batch",
                        slot, lane.name, e);
            }
            try {
                offerMarketDataTicks(lane);
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.ERROR,
                        "order slot {0} {1}: failed to offer market data tick",
                        slot, lane.name, e);
            }
            if (batch.lane() == OrderSlotBatchCodec.Lane.UPDATE) {
                try {
                    offerOrderBookSnapshots(lane);
                } catch (RuntimeException e) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.ERROR,
                            "order slot {0} {1}: failed to offer order book snapshot",
                            slot, lane.name, e);
                }
            }
            try {
                offerTradeHistoryBatches(lane);
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.ERROR,
                        "order slot {0} {1}: failed to offer trade history batch",
                        slot, lane.name, e);
            }
        }

        private void processMessage(LaneBuffers lane, OrderIngressCodec.Message message) {
            handled.incrementAndGet();
            try {
                dispatch(lane, message);
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.ERROR,
                        "order slot {0}: failed to process batched ingress message",
                        slot, e);
            }
        }

        /** 把本入站批次产生的 history 事件一次性交给 history 模块的批量接收接口。 */
        private void flushHistoryBatch(LaneBuffers lane) {
            if (replayOutputs != null) {
                // 历史事件不属于 Aeron 队列产出；回放期间不能直接重复写历史库，也不能留给
                // 正常消费后的第一批顺带刷出。普通历史数据由既有历史流按自身检查点恢复。
                lane.historyBatch.drainBatch();
                return;
            }
            if (!lane.historyBatch.hasPending()) {
                return;
            }
            lane.historyBatch.flushBatch();
        }

        private void offerAccountBatches(
                LaneBuffers lane, OrderSlotBatchCodec.DecodedBatch batch) {
            if (lane.accountCommands.isEmpty()) {
                return;
            }
            try {
                if (batch.lane() == OrderSlotBatchCodec.Lane.INSERT) {
                    // insert 线只产出新单冻结账单，走 Account Freeze WAL 3100。
                    offerFreezeCommandBatches(lane, batch);
                } else {
                    // update 线把解冻（Release）与成交结算（SettleFill）按产出顺序合批，
                    // 一起走 Account Settle WAL 3101。
                    offerSettleCommandBatches(lane, batch);
                }
            } finally {
                lane.accountCommands.clear();
                // SettleFill/Freeze 字段已同步编码进批次信封并完成 offer（Aeron 同步拷贝/回放 clone），整批归还池。
                lane.settleFillPool.reset();
                lane.freezePool.reset();
            }
        }

        /** 把本 lane 本批次完结的委托按批次信封发送到 order-slot-N-history-aeron。 */
        private void offerOrderHistoryBatches(LaneBuffers lane) {
            if (lane.orderHistory.isEmpty()) {
                return;
            }
            try {
                int total = lane.orderHistory.size();
                for (int from = 0; from < total;
                        from += OrderHistoryBatchCodec.MAX_RECORDS) {
                    int to = Math.min(total, from + OrderHistoryBatchCodec.MAX_RECORDS);
                    int needed = OrderHistoryBatchCodec.encodedLength(to - from);
                    byte[] target = ensureOutboundBuffer(lane, needed);
                    int length = OrderHistoryBatchCodec.encode(
                            slot, lane.orderHistory, from, to, target);
                    offerDirect(orderHistoryPublication, lane.outboundEncodeBuffer, length, lane);
                }
            } finally {
                // encode 已把字段写入复用缓冲 / 回放输出保留独立拷贝，记录可整批归还池。
                lane.orderHistory.clear();
                lane.orderHistoryPool.reset();
            }
        }

        /**
         * update 线程 freezeAck 撮合后在本批收集的成交记录集按交易对聚合为行情：
         * 开高低收取本批第一/最高/最低/最后一笔成交价，总数量/总金额累加，
         * 时间取本批最后一条成交记录的 executedAtMicros；每个交易对发一条
         * {@link MarketDataTickCodec} 消息到共享行情队列（当前仅消息传输，不含 kline）。
         *
         * <p>必须在 {@link #offerTradeHistoryBatches(LaneBuffers)} 清空成交列表之前调用。</p>
         */
        private void offerMarketDataTicks(LaneBuffers lane) {
            if (lane.tradeHistory.isEmpty()) {
                return;
            }
            for (MarketDataTick tick : MarketDataAggregator.aggregate(lane.tradeHistory)) {
                offer(marketDataPublication, MarketDataTickCodec.encode(slot, tick), lane);
            }
        }

        /**
         * update 线程批次撮合结束后读取盘口快照：OrderBook 是本线程独占写的单写者结构，
         * 只有这里读取才不会和撮合并发。对本 Slot 内盘口版本号发生变化的交易对，
         * 取前 {@link #orderBookDepth} 档（买盘降序 / 卖盘升序，档位带聚合总数量与订单数），
         * 按 {@link OrderBookSnapshotCodec} 发到独立的盘口快照队列（默认 Stream 1800），
         * 由 websocket 模块消费并按固定周期推送给订阅用户。
         *
         * <p>版本号未变化的交易对不重复发布；发送失败只会影响盘口推送，不改变撮合/结算结果。</p>
         */
        private void offerOrderBookSnapshots(LaneBuffers lane) {
            long timestampMicros = HighResClock.epochMicros();
            for (Integer symbolId : service.symbolIds()) {
                long version = service.bookVersion(symbolId);
                Long published = publishedBookVersions.get(symbolId);
                if (published != null && published == version) {
                    continue;
                }
                OrderBookSnapshot snapshot = service.depthSnapshot(
                        symbolId, orderBookDepth, timestampMicros);
                if (snapshot == null) {
                    continue;
                }
                if (tryOffer(orderBookPublication,
                        OrderBookSnapshotCodec.encode(slot, snapshot), lane)) {
                    publishedBookVersions.put(symbolId, version);
                }
            }
        }

        /**
         * 盘口快照专用非阻塞 offer：websocket 模块未启动（Aeron 无订阅者返回 NOT_CONNECTED）
         * 或短暂背压时直接计数丢弃，绝不能让撮合主链路停在盘口推送队列上。版本号保持旧值，
         * 下一个 update 批次会重新尝试发送该交易对的最新完整快照。
         */
        private boolean tryOffer(
                Publication publication, byte[] payload, LaneBuffers lane) {
            Consumer<AeronReplayOutput> replayOutput = replayOutputs;
            if (replayOutput != null) {
                replayOutput.accept(new AeronReplayOutput(slot, publication, payload, true));
                return true;
            }
            UnsafeBuffer sendBuffer = lane.sendBuffer;
            if (payload.length > sendBuffer.capacity()) {
                sendBuffer = new UnsafeBuffer(new byte[payload.length]);
                lane.sendBuffer = sendBuffer;
            }
            sendBuffer.putBytes(0, payload, 0, payload.length);
            long result = publication.offer(sendBuffer, 0, payload.length);
            if (result >= 0L) {
                return true;
            }
            orderBookDropped.incrementAndGet();
            return false;
        }

        /** 把本 lane 本批次的撮合成交记录按批次发到 order-slot-N-trade-aeron。 */
        private void offerTradeHistoryBatches(LaneBuffers lane) {
            if (lane.tradeHistory.isEmpty()) {
                return;
            }
            try {
                int total = lane.tradeHistory.size();
                for (int from = 0; from < total;
                        from += TradeHistoryBatchCodec.MAX_RECORDS) {
                    int to = Math.min(total, from + TradeHistoryBatchCodec.MAX_RECORDS);
                    int needed = TradeHistoryBatchCodec.encodedLength(to - from);
                    byte[] target = ensureOutboundBuffer(lane, needed);
                    int length = TradeHistoryBatchCodec.encode(
                            slot, lane.tradeHistory, from, to, target);
                    offerDirect(tradeHistoryPublication, lane.outboundEncodeBuffer, length, lane);
                }
            } finally {
                // 必须在 offerMarketDataTicks（读 tradeHistory 字段）与 encode 都完成后才归还池。
                lane.tradeHistory.clear();
                lane.tradeHistoryPool.reset();
            }
        }

        /**
         * insert 线冻结账单在回调阶段只收集 Freeze 记录，offer 阶段把本批记录直接编码进
         * 复用缓冲的批次信封发到 Account Freeze WAL 3100；每批最多 1000 条命令。
         */
        private void offerFreezeCommandBatches(
                LaneBuffers lane, OrderSlotBatchCodec.DecodedBatch batch) {
            AccountCommandBatchCodec.Source source = new AccountCommandBatchCodec.Source(
                    slot, batch.lane(), batch.sequence());
            int total = lane.accountCommands.size();
            for (int from = 0; from < total;
                    from += OUTBOUND_BATCH_RECORDS) {
                int to = Math.min(total, from + OUTBOUND_BATCH_RECORDS);
                int needed = AccountCommandBatchCodec.freezeCommandsLength(
                        lane.accountCommands, from, to, source);
                byte[] target = ensureOutboundBuffer(lane, needed);
                int length = AccountCommandBatchCodec.encodeFreezeCommandsInto(
                        lane.accountCommands, from, to, source, target);
                offerDirect(accountFreezeWalPublication, lane.outboundEncodeBuffer, length, lane);
            }
        }

        /**
         * update 线把解冻（Release）与成交结算（SettleFill）按产出顺序合并编码为同一批次
         * 信封发到 Account Settle WAL 3101；每批最多 1000 条命令。
         */
        private void offerSettleCommandBatches(
                LaneBuffers lane, OrderSlotBatchCodec.DecodedBatch batch) {
            AccountCommandBatchCodec.Source source = new AccountCommandBatchCodec.Source(
                    slot, batch.lane(), batch.sequence());
            int total = lane.accountCommands.size();
            for (int from = 0; from < total;
                    from += OUTBOUND_BATCH_RECORDS) {
                int to = Math.min(total, from + OUTBOUND_BATCH_RECORDS);
                int needed = AccountCommandBatchCodec.settleCommandsLength(
                        lane.accountCommands, from, to, source);
                byte[] target = ensureOutboundBuffer(lane, needed);
                int length = AccountCommandBatchCodec.encodeSettleCommandsInto(
                        lane.accountCommands, from, to, source, target);
                offerDirect(accountSettleWalPublication, lane.outboundEncodeBuffer, length, lane);
            }
        }

        /**
         * 产出本 update 入站批次的 settle 批次记录：携带本批的批次序列号与本批消费消息数，
         * 发到 account-settle-wal 供 WAL 回补 settle 水位。无论本批是否产生结算命令都必须发出。
         */
        private void offerSettleBatchRecord(
                LaneBuffers lane, OrderSlotBatchCodec.DecodedBatch batch) {
            byte[] record = SettleBatchRecordCodec.encode(
                    slot, batch.sequence(), batch.recordCount());
            offer(accountSettleWalPublication, record, lane);
        }

        /**
         * 向 WAL 的 settle ack 控制流确认本 update 批次实际出现的原始消息类型。
         * 同一个批次共享批次 sequence，因此按 CANCEL/FREEZE_ACK 分别产出一个条目；
         * 该控制记录只更新 consumed 进度，不写 WAL、不路由下游，也不影响
         * {@link #offerSettleBatchRecord} 的 settle 水位。
         */
        private void offerSettleAckBatchRecord(
                LaneBuffers lane, OrderSlotBatchCodec.DecodedBatch batch) {
            boolean hasCancel = false;
            boolean hasFreezeAck = false;
            for (OrderIngressCodec.Message message : batch.messages()) {
                if (message instanceof OrderIngressCodec.Cancel) {
                    hasCancel = true;
                } else if (message instanceof OrderIngressCodec.FreezeAck) {
                    hasFreezeAck = true;
                }
            }
            List<SettleAckBatchRecordCodec.Entry> entries = new ArrayList<>(2);
            if (hasCancel) {
                entries.add(new SettleAckBatchRecordCodec.Entry(
                        slot, SettleAckBatchRecordCodec.MsgType.CANCEL, batch.sequence()));
            }
            if (hasFreezeAck) {
                entries.add(new SettleAckBatchRecordCodec.Entry(
                        slot, SettleAckBatchRecordCodec.MsgType.FREEZE_ACK, batch.sequence()));
            }
            if (entries.isEmpty()) {
                return;
            }
            tryOfferSettleAck(
                    lane, SettleAckBatchRecordCodec.encode(entries));
        }

        /**
         * settle ack 是 consumed 进度优化，不是撮合/结算业务消息：WAL 未启动/未订阅时直接
         * 丢弃，普通背压则短暂重试；绝不能让 Order update 线程因为可选的进度确认阻塞。
         */
        private void tryOfferSettleAck(LaneBuffers lane, byte[] payload) {
            Consumer<AeronReplayOutput> replayOutput = replayOutputs;
            if (replayOutput != null) {
                replayOutput.accept(new AeronReplayOutput(slot, settleAckPublication, payload, false));
                return;
            }
            UnsafeBuffer sendBuffer = lane.sendBuffer;
            if (payload.length > sendBuffer.capacity()) {
                sendBuffer = new UnsafeBuffer(new byte[payload.length]);
                lane.sendBuffer = sendBuffer;
            }
            sendBuffer.putBytes(0, payload, 0, payload.length);
            long result = settleAckPublication.offer(sendBuffer, 0, payload.length);
            if (result >= 0L) {
                return;
            }
            if (result == Publication.NOT_CONNECTED || result == Publication.CLOSED) {
                settleAckDropped.incrementAndGet();
                return;
            }
            while (running) {
                LockSupport.parkNanos(100_000L);
                result = settleAckPublication.offer(sendBuffer, 0, payload.length);
                if (result >= 0L) {
                    return;
                }
                if (result == Publication.NOT_CONNECTED || result == Publication.CLOSED) {
                    settleAckDropped.incrementAndGet();
                    return;
                }
            }
            settleAckDropped.incrementAndGet();
        }

        /**
         * 产出本 insert 入站批次的 freeze 批次记录：携带本批的批次序列号与本批消费消息数，
         * 发到 account-freeze-wal 供 WAL 回补 freeze aeron 水位。无论本批是否产生冻结命令都必须发出。
         */
        private void offerFreezeBatchRecord(
                LaneBuffers lane, OrderSlotBatchCodec.DecodedBatch batch) {
            byte[] record = FreezeBatchRecordCodec.encode(
                    slot, batch.sequence(), batch.recordCount());
            offer(accountFreezeWalPublication, record, lane);
        }

        private void dispatch(LaneBuffers lane, OrderIngressCodec.Message message) {
            try {
                long startedNanos = System.nanoTime();
                switch (message) {
                    case OrderIngressCodec.NewOrder newOrder -> {
                        newOrders.incrementAndGet();
                        try {
                            service.submitAsync(
                                    lane, newOrder.request(), newOrder.correlationId());
                        } finally {
                            long ended = System.nanoTime();
                            lane.newOrderTiming.add(ended - startedNanos);
                        }
                    }
                    case OrderIngressCodec.Cancel cancel -> {
                        cancels.incrementAndGet();
                        try {
                            service.cancelAsync(
                                    lane, cancel.orderId(), cancel.userId(),
                                    cancel.symbolId(), cancel.correlationId());
                        } finally {
                            long ended = System.nanoTime();
                            lane.cancelTiming.add(ended - startedNanos);
                        }
                    }
                    case OrderIngressCodec.FreezeAck ack -> {
                        freezeAcks.incrementAndGet();
                        try {
                            service.onFreezeAck(
                                    lane, ack.orderId(), ack.freezeId(), ack.userId(),
                                    ack.symbolId(), ack.result());
                        } finally {
                            long ended = System.nanoTime();
                            lane.freezeAckTiming.add(ended - startedNanos);
                        }
                    }
                }
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.ERROR, "order slot {0}: failed to process ingress message", slot, e);
            }
        }

        private LaneBuffers requireLane(OrderLaneContext context) {
            if (context instanceof LaneBuffers lane) {
                return lane;
            }
            throw laneContextRequired();
        }

        private IllegalStateException laneContextRequired() {
            return new IllegalStateException(
                    "order slot " + slot + " callback requires OrderLaneContext");
        }

        @Override
        public void freeze(
                long userId, long orderId, long freezeId,
                int symbolId, int accountId, long amount) {
            throw laneContextRequired();
        }

        @Override
        public void freeze(
                OrderLaneContext context,
                long userId, long orderId, long freezeId,
                int symbolId, int accountId, long amount) {
            LaneBuffers lane = requireLane(context);
            AccountCommandCodec.Freeze freeze = lane.freezePool.acquire();
            freeze.set(userId, orderId, freezeId, symbolId, accountId, amount);
            lane.accountCommands.add(freeze);
        }

        @Override
        public void release(long userId, long orderId, int accountId, long amount) {
            throw laneContextRequired();
        }

        @Override
        public void release(
                OrderLaneContext context,
                long userId, long orderId, int accountId, long amount) {
            requireLane(context).accountCommands.add(
                    new AccountCommandCodec.Release(userId, orderId, accountId, amount));
        }

        @Override
        public void settleFill(
                long userId, long tradeId, long orderId,
                int debitAccountId, long debitAmount, int creditAccountId, long creditAmount) {
            throw laneContextRequired();
        }

        @Override
        public void settleFill(
                OrderLaneContext context,
                long userId, long tradeId, long orderId,
                int debitAccountId, long debitAmount, int creditAccountId, long creditAmount) {
            LaneBuffers lane = requireLane(context);
            AccountCommandCodec.SettleFill fill = lane.settleFillPool.acquire();
            fill.set(userId, tradeId, orderId,
                    debitAccountId, debitAmount, creditAccountId, creditAmount);
            lane.accountCommands.add(fill);
        }

        @Override
        public boolean enabled() {
            return historySink.enabled();
        }

        @Override
        public void onTrade(
                long tradeId, int symbolId, long price, long quantity, long amount,
                long takerOrderId, long makerOrderId, byte takerSide, long executedAtMicros) {
            throw laneContextRequired();
        }

        @Override
        public void onTrade(
                OrderLaneContext context,
                long tradeId, int symbolId, long price, long quantity, long amount,
                long takerOrderId, long makerOrderId, byte takerSide, long executedAtMicros) {
            requireLane(context).historyBatch.onTrade(
                    tradeId, symbolId, price, quantity, amount,
                    takerOrderId, makerOrderId, takerSide, executedAtMicros);
        }

        @Override
        public void onOrder(
                long orderId, long userId, int symbolId, byte side, byte status,
                long price, long quantity, long filledQuantity, long remainingQuantity,
                long createdAtMicros, long updatedAtMicros) {
            throw laneContextRequired();
        }

        @Override
        public void onOrder(
                OrderLaneContext context,
                long orderId, long userId, int symbolId, byte side, byte status,
                long price, long quantity, long filledQuantity, long remainingQuantity,
                long createdAtMicros, long updatedAtMicros) {
            requireLane(context).historyBatch.onOrder(
                    orderId, userId, symbolId, side, status,
                    price, quantity, filledQuantity, remainingQuantity,
                    createdAtMicros, updatedAtMicros);
        }

        @Override
        public void onReject(
                long orderId, long userId, int symbolId, byte side, byte reason,
                long price, long quantity, long failedAtMicros) {
            throw laneContextRequired();
        }

        @Override
        public void onReject(
                OrderLaneContext context,
                long orderId, long userId, int symbolId, byte side, byte reason,
                long price, long quantity, long failedAtMicros) {
            requireLane(context).historyBatch.onReject(
                    orderId, userId, symbolId, side, reason,
                    price, quantity, failedAtMicros);
        }

        @Override
        public void onFundsFlow(
                long userId, int accountId, byte op, long orderId, long tradeId,
                long amount, long availableAfter, long frozenAfter, long occurredAtMicros) {
            throw laneContextRequired();
        }

        @Override
        public void onFundsFlow(
                OrderLaneContext context,
                long userId, int accountId, byte op, long orderId, long tradeId,
                long amount, long availableAfter, long frozenAfter, long occurredAtMicros) {
            requireLane(context).historyBatch.onFundsFlow(
                    userId, accountId, op, orderId, tradeId,
                    amount, availableAfter, frozenAfter, occurredAtMicros);
        }

        @Override
        public void onOrderHistory(
                OrderLaneContext context,
                long orderId,
                long userId,
                int symbolId,
                byte side,
                byte status,
                long price,
                long quantity,
                long filledQuantity,
                long remainingQuantity,
                long createdAtMicros,
                long updatedAtMicros) {
            LaneBuffers lane = requireLane(context);
            OrderHistoryRecord record = lane.orderHistoryPool.acquire();
            record.set(
                    orderId, userId, symbolId, side, status, price, quantity,
                    filledQuantity, remainingQuantity, createdAtMicros, updatedAtMicros);
            lane.orderHistory.add(record);
        }

        @Override
        public void onTradeHistory(
                OrderLaneContext context,
                long tradeId,
                int symbolId,
                long price,
                long quantity,
                long amount,
                long takerOrderId,
                long makerOrderId,
                byte takerSide,
                long executedAtMicros) {
            LaneBuffers lane = requireLane(context);
            TradeHistoryRecord record = lane.tradeHistoryPool.acquire();
            record.set(
                    tradeId, symbolId, price, quantity, amount,
                    takerOrderId, makerOrderId, takerSide, executedAtMicros);
            lane.tradeHistory.add(record);
        }

        /**
         * 无法形成 OrderRecord 的请求级拒单（下单校验失败、撤单拒绝等）：由出口直接构建 REJECTED
         * 通知消息存入本批次结果集（调用方不再构造通知记录）。
         */
        @Override
        public void onRequestRejected(
                OrderLaneContext context,
                long orderId,
                long userId,
                int symbolId,
                byte rejectReason,
                long quantity,
                long submittedAtMicros,
                long submittedAtNanos,
                long updatedAtMicros,
                String clientOrderId) {
            LaneBuffers lane = requireLane(context);
            lane.notifications.add(orderId).reset(
                    orderId,
                    userId,
                    symbolId,
                    OrderStatus.REJECTED.code(),
                    rejectReason,
                    quantity,
                    0L,
                    0L,
                    submittedAtMicros,
                    submittedAtNanos,
                    updatedAtMicros,
                    clientOrderId);
        }

        /**
         * 冻结成功或冻结失败：直接生成一条 {@link OrderNotificationRecord} 作为本批次该委托的
         * 可变通知消息存入（不经过临时 Record→Draft 复制）；同 orderId 已有消息时原地覆盖。
         */
        @Override
        public void onOrderCreated(
                OrderLaneContext context,
                OrderRecord record,
                byte rejectReason,
                long updatedAtMicros) {
            if (record == null) {
                return;
            }
            LaneBuffers lane = requireLane(context);
            OrderNotificationRecord existing = lane.notifications.get(record.orderId);
            if (existing != null) {
                existing.overwriteFromOrder(record, rejectReason, updatedAtMicros);
            } else {
                lane.notifications.add(record.orderId).reset(
                        record.orderId,
                        record.userId,
                        record.symbolId,
                        record.status,
                        rejectReason,
                        record.quantity,
                        record.filledQuantity,
                        record.filledAmount,
                        record.submittedAtMicros > 0L
                                ? record.submittedAtMicros : record.createdAtMicros,
                        record.submittedAtNanos,
                        updatedAtMicros,
                        record.clientOrderId);
            }
        }

        /** 非成交状态更新（拒单/撤单/尘量关闭/无成交 IOC 取消）：复用已有消息原地更新。 */
        @Override
        public void onOrderStatus(
                OrderLaneContext context,
                OrderRecord record,
                byte rejectReason,
                long updatedAtMicros) {
            if (record == null) {
                return;
            }
            LaneBuffers lane = requireLane(context);
            OrderNotificationRecord existing = lane.notifications.get(record.orderId);
            if (existing != null) {
                existing.overwriteFromOrder(record, rejectReason, updatedAtMicros);
            } else {
                lane.notifications.add(record.orderId).reset(
                        record.orderId,
                        record.userId,
                        record.symbolId,
                        record.status,
                        rejectReason,
                        record.quantity,
                        record.filledQuantity,
                        record.filledAmount,
                        record.submittedAtMicros > 0L
                                ? record.submittedAtMicros : record.createdAtMicros,
                        record.submittedAtNanos,
                        updatedAtMicros,
                        record.clientOrderId);
            }
        }

        /**
         * 成交事件（taker/maker）：取出本批次已有通知消息复用，修改状态为部分成交/完全成交，
         * 累加成交数量与成交金额、更新状态与更新时间；本批次没有该委托的通知消息时
         * （例如跨批次挂单被后续 taker 成交）按订单当前累计状态新建一条。
         */
        @Override
        public void onOrderFill(
                OrderLaneContext context,
                OrderRecord record,
                long fillQuantity,
                long fillAmount,
                long updatedAtMicros) {
            if (record == null) {
                return;
            }
            LaneBuffers lane = requireLane(context);
            OrderNotificationRecord existing = lane.notifications.get(record.orderId);
            if (existing != null) {
                existing.applyFill(fillQuantity, fillAmount, record.status, updatedAtMicros);
            } else {
                lane.notifications.add(record.orderId).reset(
                        record.orderId,
                        record.userId,
                        record.symbolId,
                        record.status,
                        RejectReason.NONE.code(),
                        record.quantity,
                        record.filledQuantity,
                        record.filledAmount,
                        record.submittedAtMicros > 0L
                                ? record.submittedAtMicros : record.createdAtMicros,
                        record.submittedAtNanos,
                        updatedAtMicros,
                        record.clientOrderId);
            }
        }

        /**
         * 把本批次委托通知结果集发到 order-notify-aeron（默认 Stream 1950）。
         *
         * <p>通知是 best-effort 实时消息：websocket 未启动/无订阅者或队列背压时直接丢弃，
         * 绝不阻塞 Order update 主线程。启动回放产生的历史通知不补发。</p>
         */
        private void offerOrderNotifications(LaneBuffers lane) {
            int recordCount = lane.notifications.size();
            if (recordCount == 0) {
                return;
            }
            try {
                if (replayOutputs != null) {
                    // 启动回放的旧批次不向 websocket 重放实时通知。
                    return;
                }
                OrderNotificationRecord[] records = lane.notifications.records();
                for (int from = 0; from < recordCount;
                        from += OrderNotificationBatchCodec.MAX_RECORDS) {
                    int to = Math.min(recordCount,
                            from + OrderNotificationBatchCodec.MAX_RECORDS);
                    int length = OrderNotificationBatchCodec.encode(
                            slot, records, from, to, lane.notifyEncodeBytes);
                    if (tryOfferNotification(
                            orderNotifyPublication, lane.notifyEncodeBuffer, length)) {
                        orderNotifySent.addAndGet(to - from);
                    } else {
                        orderNotifyDropped.addAndGet(to - from);
                    }
                }
            } finally {
                lane.notifications.clear();
            }
        }

        /**
         * 委托通知专用非阻塞 offer：无订阅者（NOT_CONNECTED）或背压时直接返回 false 丢弃，
         * 与盘口快照队列一样不控流、不阻塞 Order update 主线程；payload 已在 lane 复用编码
         * 缓冲中，直接 offer 不再二次拷贝。
         */
        private boolean tryOfferNotification(
                Publication publication, UnsafeBuffer payload, int length) {
            return publication.offer(payload, 0, length) >= 0L;
        }

        /**
         * 每条执行线程使用自己的发送缓冲；先把编码结果拷入本线程的复用缓冲，再 offer。
         *
         * <p>下游结果/WAL 队列背压时只能阻塞重试，不能超时丢弃本 Worker 已经处理的消息；
         * 只有任务关闭或 Publication 已关闭这类不可恢复情况才返回失败。</p>
         */
        private boolean offer(
                Publication publication, byte[] payload, LaneBuffers lane) {
            Consumer<AeronReplayOutput> replayOutput = replayOutputs;
            if (replayOutput != null) {
                replayOutput.accept(new AeronReplayOutput(slot, publication, payload, false));
                return true;
            }
            UnsafeBuffer sendBuffer = lane.sendBuffer;
            if (payload.length > sendBuffer.capacity()) {
                // 批次信封远大于单条命令，按本次 payload 扩到足够容量；仍由该执行线程复用。
                sendBuffer = new UnsafeBuffer(new byte[payload.length]);
                lane.sendBuffer = sendBuffer;
            }
            sendBuffer.putBytes(0, payload, 0, payload.length);
            while (running) {
                long result = publication.offer(sendBuffer, 0, payload.length);
                if (result >= 0L) {
                    return true;
                }
                if (result == Publication.CLOSED) {
                    dropped.incrementAndGet();
                    return false;
                }
                // 背压：短暂 park 后无限重试，等待下游恢复；不设超时，保证消息最终发出。
                LockSupport.parkNanos(100_000L);
            }
            dropped.incrementAndGet();
            return false;
        }

        /** 返回容量至少 {@code required} 的 lane 复用出站编码缓冲；不足时扩容并重建 UnsafeBuffer 视图。 */
        private static byte[] ensureOutboundBuffer(LaneBuffers lane, int required) {
            if (lane.outboundEncodeBytes.length < required) {
                lane.outboundEncodeBytes = new byte[required];
                lane.outboundEncodeBuffer = new UnsafeBuffer(lane.outboundEncodeBytes);
            }
            return lane.outboundEncodeBytes;
        }

        /**
         * 直接 offer 已编码在 lane 复用缓冲中的批次信封（不再拷贝到 sendBuffer）。
         * 回放路径必须保留独立副本（复用缓冲下一批会被覆盖）；正常路径 Aeron offer 同步拷贝。
         */
        private boolean offerDirect(
                Publication publication, UnsafeBuffer payload, int length, LaneBuffers lane) {
            Consumer<AeronReplayOutput> replayOutput = replayOutputs;
            if (replayOutput != null) {
                byte[] copy = new byte[length];
                payload.getBytes(0, copy, 0, length);
                replayOutput.accept(new AeronReplayOutput(slot, publication, copy, false));
                return true;
            }
            while (running) {
                long result = publication.offer(payload, 0, length);
                if (result >= 0L) {
                    return true;
                }
                if (result == Publication.CLOSED) {
                    dropped.incrementAndGet();
                    return false;
                }
                // 背压：短暂 park 后无限重试，等待下游恢复；不设超时，保证消息最终发出。
                LockSupport.parkNanos(100_000L);
            }
            dropped.incrementAndGet();
            return false;
        }

        @Override
        public void close() {
            running = false;
            lanes.close();
            try {
                service.close();
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "order slot {0}: failed to close OrderService", slot, e);
            }
            try {
                insertSubscription.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
            try {
                updateSubscription.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
            try {
                orderHistoryPublication.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
            try {
                tradeHistoryPublication.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
    }
}
