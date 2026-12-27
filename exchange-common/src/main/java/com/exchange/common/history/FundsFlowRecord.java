package com.exchange.common.history;

import java.util.Objects;

/**
 * 账户资金流水记录：一次余额变动一行，由 Account Slot 通过 {@code account-funds-flow-aeron}
 * 批次发送到 history 模块，由 history 写入 QuestDB {@code mf_funds_flow}。
 *
 * <p>{@code eventId} 由 Account Slot 生产端生成并随消息固定编码，归档回放/重复投递时保持
 * 不变，与 {@code occurredAtMicros} 一起作为 QuestDB DEDUP 键 {@code (occurred_at, event_id)}。</p>
 *
 * <p><b>可变性约定：</b>为配合生产端（{@code AeronFundsFlowSink}）与消费端
 * （{@code FundsFlowConsumer} / {@code ArchiveReplayConsumer}）的对象池复用，本类型为可变类，
 * 池化路径会通过 {@link #set} 原地覆盖字段（字段全部为原始类型，老年代池对象不产生跨代引用）。
 * 池化路径传入 {@code FundsFlowWriter} / {@code FundsFlowConsumer} 的记录仅在当次调用期间有效，
 * 如需在调用返回后继续持有（缓存、异步、测试断言等），请使用 {@link #copy()} 复制独立实例。
 * 非池化路径仍可通过 10 参构造创建独立实例。</p>
 */
public final class FundsFlowRecord {

    private long eventId;
    private long userId;
    private int accountId;
    private byte op;
    private long orderId;
    private long tradeId;
    private long amount;
    private long availableAfter;
    private long frozenAfter;
    private long occurredAtMicros;

    /** 供对象池预分配的空实例；使用前必须调用 {@link #set} 或使用 10 参构造。 */
    public FundsFlowRecord() {
    }

    public FundsFlowRecord(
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
        set(eventId, userId, accountId, op, orderId, tradeId, amount,
                availableAfter, frozenAfter, occurredAtMicros);
    }

    /** 原地覆盖全部字段（对象池复用）；返回 {@code this} 便于链式调用。 */
    public FundsFlowRecord set(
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
        this.eventId = eventId;
        this.userId = userId;
        this.accountId = accountId;
        this.op = op;
        this.orderId = orderId;
        this.tradeId = tradeId;
        this.amount = amount;
        this.availableAfter = availableAfter;
        this.frozenAfter = frozenAfter;
        this.occurredAtMicros = occurredAtMicros;
        return this;
    }

    /** 复制当前字段为独立实例（需要长期持有记录引用时使用）。 */
    public FundsFlowRecord copy() {
        return new FundsFlowRecord(
                eventId, userId, accountId, op, orderId, tradeId,
                amount, availableAfter, frozenAfter, occurredAtMicros);
    }

    public long eventId() {
        return eventId;
    }

    public long userId() {
        return userId;
    }

    public int accountId() {
        return accountId;
    }

    public byte op() {
        return op;
    }

    public long orderId() {
        return orderId;
    }

    public long tradeId() {
        return tradeId;
    }

    public long amount() {
        return amount;
    }

    public long availableAfter() {
        return availableAfter;
    }

    public long frozenAfter() {
        return frozenAfter;
    }

    public long occurredAtMicros() {
        return occurredAtMicros;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof FundsFlowRecord that)) {
            return false;
        }
        return eventId == that.eventId
                && userId == that.userId
                && accountId == that.accountId
                && op == that.op
                && orderId == that.orderId
                && tradeId == that.tradeId
                && amount == that.amount
                && availableAfter == that.availableAfter
                && frozenAfter == that.frozenAfter
                && occurredAtMicros == that.occurredAtMicros;
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventId, userId, accountId, op, orderId, tradeId,
                amount, availableAfter, frozenAfter, occurredAtMicros);
    }

    @Override
    public String toString() {
        return "FundsFlowRecord[eventId=" + eventId
                + ", userId=" + userId
                + ", accountId=" + accountId
                + ", op=" + op
                + ", orderId=" + orderId
                + ", tradeId=" + tradeId
                + ", amount=" + amount
                + ", availableAfter=" + availableAfter
                + ", frozenAfter=" + frozenAfter
                + ", occurredAtMicros=" + occurredAtMicros + ']';
    }
}
