package com.exchange.common.history;

import com.exchange.common.context.OrderLaneContext;
import java.util.List;

/**
 * 通用历史事件写入出口（被拒委托等 Kafka 事件；旧成交/委托快照/资金流水接口保留兼容）。
 * 委托终态、撮合成交与账户资金流水分别由 {@code OrderHistorySink}、{@code TradeHistorySink}、
 * {@code FundsFlowSink} 进入专用 Aeron 队列。
 *
 * <p>契约（调用点在撮合与账户热路径上，必须严格遵守）：</p>
 * <ul>
 *   <li>实现方不得阻塞：内部只能做「拷入预分配槽位 + 发布」，Kafka 发送或落盘在独立线程完成；</li>
 *   <li>实现方不得抛异常：历史下游故障不能影响撮合/结算；</li>
 *   <li>尽力而为：队列满时丢弃并计数，WAL 才是权威事实源，历史数据用于查询与分析。</li>
 * </ul>
 *
 * <p>时间单位统一为 epoch <b>微秒</b>（QuestDB 时间戳精度）。价格/数量为本项目的定点整数，
 * 精度（priceScale/quantityScale）由调用方通过配置或查询侧换算，这里原样透传。</p>
 */
public interface HistorySink {

    /** 空实现：历史库未启用时的默认装配，零开销。 */
    HistorySink NOOP = new HistorySink() {
        @Override
        public void onTrade(
                long tradeId,
                int symbolId,
                long price,
                long quantity,
                long amount,
                long takerOrderId,
                long makerOrderId,
                byte takerSide,
                long executedAtMicros) {
        }

        @Override
        public void onOrder(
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
        }

        @Override
        public void onReject(
                long orderId,
                long userId,
                int symbolId,
                byte side,
                byte reason,
                long price,
                long quantity,
                long failedAtMicros) {
        }

        @Override
        public void onFundsFlow(
                long userId,
                int accountId,
                byte op,
                long orderId,
                long tradeId,
                long amount,
                long availableAfter,
                long frozenAfter,
                long occurredAtMicros) {
        }

        @Override
        public HistoryStats stats() {
            return HistoryStats.EMPTY;
        }

        @Override
        public boolean enabled() {
            return false;
        }
    };

    /**
     * 成交回报（兼容接口；OrderService 已改为 {@code TradeHistorySink} → mf_trade 专用队列，不再调用）。
     */
    void onTrade(
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long amount,
            long takerOrderId,
            long makerOrderId,
            byte takerSide,
            long executedAtMicros);

    /** 按 Order lane 上下文投递成交历史；默认忽略上下文回到旧签名。 */
    default void onTrade(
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
        onTrade(tradeId, symbolId, price, quantity, amount,
                takerOrderId, makerOrderId, takerSide, executedAtMicros);
    }

    /**
     * 委托状态快照。同一 orderId 的后续调用覆盖前一次（QuestDB dedup upsert，
     * 以 createdAt 作为稳定主键时间戳），因此 createdAtMicros 在委托生命周期内必须保持不变。
     *
     * <p>当前 {@code OrderService} 不再在委托事件路径上逐条调用本方法；委托快照后续由
     * 影子状态定时全量备份写入。</p>
     */
    void onOrder(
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
            long updatedAtMicros);

    /** 按 Order lane 上下文投递委托历史；默认忽略上下文回到旧签名。 */
    default void onOrder(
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
        onOrder(orderId, userId, symbolId, side, status, price, quantity,
                filledQuantity, remainingQuantity, createdAtMicros, updatedAtMicros);
    }

    /** 被拒绝委托（含失败的冻结、非法参数、重复委托等）。 */
    void onReject(
            long orderId,
            long userId,
            int symbolId,
            byte side,
            byte reason,
            long price,
            long quantity,
            long failedAtMicros);

    /** 按 Order lane 上下文投递拒绝历史；默认忽略上下文回到旧签名。 */
    default void onReject(
            OrderLaneContext context,
            long orderId,
            long userId,
            int symbolId,
            byte side,
            byte reason,
            long price,
            long quantity,
            long failedAtMicros) {
        onReject(orderId, userId, symbolId, side, reason, price, quantity, failedAtMicros);
    }

    /**
     * 资金流水：一次余额变动一行。
     *
     * @param op 见 {@link FundsOp}
     * @param availableAfter 变动后可用余额
     * @param frozenAfter    变动后冻结余额
     */
    void onFundsFlow(
            long userId,
            int accountId,
            byte op,
            long orderId,
            long tradeId,
            long amount,
            long availableAfter,
            long frozenAfter,
            long occurredAtMicros);

    /** 按 Order lane 上下文投递资金流水；默认忽略上下文回到旧签名。 */
    default void onFundsFlow(
            OrderLaneContext context,
            long userId,
            int accountId,
            byte op,
            long orderId,
            long tradeId,
            long amount,
            long availableAfter,
            long frozenAfter,
            long occurredAtMicros) {
        onFundsFlow(userId, accountId, op, orderId, tradeId,
                amount, availableAfter, frozenAfter, occurredAtMicros);
    }

    /** 是否真正在收集历史（NOOP 返回 false）。 */
    default boolean enabled() {
        return true;
    }

    /**
     * 按批次接收同一 Order/Account 消息集产生的历史事件。默认实现逐条分派到原有单事件方法，
     * 便于旧实现兼容；支持批量的实现可覆盖本方法，一次性写入自己的队列或下游。
     *
     * <p>调用方把批次所有权交给本方法，接收方必须在返回前消费完毕，不能异步保留列表或元素。
     * 不支持的事件 kind 会被拒绝；{@link HistoryEvent#FLUSH} 不作为批次事件使用。</p>
     */
    default void onBatch(List<HistoryEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }
        for (HistoryEvent event : events) {
            if (event == null) {
                throw new IllegalArgumentException("history event must not be null");
            }
            switch (event.kind) {
                case HistoryEvent.TRADE -> onTrade(
                        event.tradeId, event.symbolId, event.price, event.quantity, event.amount,
                        event.takerOrderId, event.makerOrderId, event.takerSide, event.tsMicros);
                case HistoryEvent.ORDER -> onOrder(
                        event.orderId, event.userId, event.symbolId, event.side, event.status,
                        event.price, event.quantity, event.filledQuantity, event.remainingQuantity,
                        event.tsMicros, event.updatedAtMicros);
                case HistoryEvent.REJECT -> onReject(
                        event.orderId, event.userId, event.symbolId, event.side, event.reason,
                        event.price, event.quantity, event.tsMicros);
                case HistoryEvent.FUNDS -> onFundsFlow(
                        event.userId, event.accountId, event.op, event.orderId, event.tradeId,
                        event.amount, event.availableAfter, event.frozenAfter, event.tsMicros);
                default -> throw new IllegalArgumentException(
                        "unsupported history event kind: " + event.kind);
            }
        }
    }

    /** 刷新已缓冲事件到历史库（停止服务前调用）。 */
    default void flush() {
    }

    /** 关闭并释放连接（可重复调用）。 */
    default void close() {
    }

    default HistoryStats stats() {
        return HistoryStats.EMPTY;
    }
}
