package com.exchange.account;

/**
 * 账户资金流水出口：每次余额变动（存入/冻结/释放/结算腿）产生一行。
 *
 * <p>实现方必须在当前 Account Slot 线程内完成缓冲/投递准备，不得阻塞，也不得抛异常。
 * Aeron 模式下由 bootstrap 的 {@code AeronFundsFlowSink} 按 Account Slot 缓冲，并在当前
 * 入站 WAL 信封处理结束时（{@link #flushBatch()}）封装为 {@code FundsFlowBatchCodec}
 * 批次发送到 {@code account-funds-flow-aeron}，由 history 服务归档回放后写入 QuestDB
 * {@code mf_funds_flow}。</p>
 *
 * <p>{@code eventId} 由 {@code AccountEngine} 按 Account Slot 统一生成（高 16 位 Slot +
 * 低 48 位持久化自增序号），与 {@code MatchingEngine.tradeId} 一样属于账户状态的一部分并随
 * Account 备份/快照持久化；出口实现只负责记录/发送，不再自行生成流水号。</p>
 */
@FunctionalInterface
public interface FundsFlowSink {

    /** 空实现：账户未启用历史流水出口时的默认装配。 */
    FundsFlowSink NOOP = new FundsFlowSink() {
        @Override
        public void onFundsFlow(
                long eventId,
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
        public boolean enabled() {
            return false;
        }
    };

    /**
     * 资金流水：一次余额变动一行。
     *
     * @param eventId       资金流水事件 ID（AccountEngine 生成并持久化序号）
     * @param op            见 {@link com.exchange.common.history.FundsOp}
     * @param availableAfter 变动后可用余额
     * @param frozenAfter    变动后冻结余额
     */
    void onFundsFlow(
            long eventId,
            long userId,
            int accountId,
            byte op,
            long orderId,
            long tradeId,
            long amount,
            long availableAfter,
            long frozenAfter,
            long occurredAtMicros);

    /** 是否真正在收集资金流水（NOOP 返回 false）。 */
    default boolean enabled() {
        return true;
    }

    /** 把当前入站批次累计的资金流水刷出到 Aeron 队列；默认逐条实现无需额外动作。 */
    default void flushBatch() {
    }

    /**
     * 丢弃当前批次尚未刷出的资金流水。启动回放中账户引擎仍会执行余额变更并收集流水，
     * 但此时不能直接写历史；回放完成后也必须清掉，不能留到正式消费的第一批再发送。
     */
    default void clearBatch() {
    }
}
