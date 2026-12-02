package com.me.shared.event;

import java.time.Instant;

/**
 * 资金流水事件：account 模块生产，admin 模块消费并归档。
 *
 * <p>金额一律是币种最小单位的 {@code long}，全链路不使用 {@code BigDecimal} / {@code double}。
 * {@code seq} 是同一 (userId, currency) 账户内的单调递增序号。
 *
 * <p>事件只携带日志类型 {@link FundsLogType}，下游通过 {@code logType.op()} 获取原子操作类型。
 *
 * <p>为减少账户热路径的临时对象，流水金额改为可变：账户模块先在 {@code applyOp} 前构造
 * 事件并 {@link #setBeforeAmount}，执行完余额变更后再 {@link #setAfterAmount}。事件在
 * 填完 after 之前不会离开账户批次，Fory 序列化发生在批次提交之后。
 */
public final class FundsFlowEvent {

    /** 全局资金流水序号，由账户模块的 {@code AccountSeqWatermarks#nextFlowId()} 分配。 */
    private long eventId;
    private String requestId;
    private long userId;
    private String currency;
    private FundsLogType logType;
    private long amount;
    private long availableBefore;
    private long availableAfter;
    private long frozenBefore;
    private long frozenAfter;
    private long seq;
    private Instant occurredAt;

    /** 序列化框架实例化用。 */
    public FundsFlowEvent() {
    }

    /** 热路径用：先构造固定字段，再 setBeforeAmount / setAfterAmount。 */
    public FundsFlowEvent(long eventId, String requestId, long userId, String currency,
                          FundsLogType logType, long amount, Instant occurredAt) {
        this.eventId = eventId;
        this.requestId = requestId;
        this.userId = userId;
        this.currency = currency;
        this.logType = logType;
        this.amount = amount;
        this.occurredAt = occurredAt;
    }

    /** 全量构造（测试 / 反序列化 / 一次性填充场景）。 */
    public FundsFlowEvent(long eventId, String requestId, long userId, String currency,
                          FundsLogType logType, long amount, long availableBefore,
                          long availableAfter, long frozenBefore, long frozenAfter,
                          long seq, Instant occurredAt) {
        this.eventId = eventId;
        this.requestId = requestId;
        this.userId = userId;
        this.currency = currency;
        this.logType = logType;
        this.amount = amount;
        this.availableBefore = availableBefore;
        this.availableAfter = availableAfter;
        this.frozenBefore = frozenBefore;
        this.frozenAfter = frozenAfter;
        this.seq = seq;
        this.occurredAt = occurredAt;
    }

    /** 余额变更前调用。 */
    public void setBeforeAmount(long availableBefore, long frozenBefore) {
        this.availableBefore = availableBefore;
        this.frozenBefore = frozenBefore;
    }

    /** 余额变更后调用；seq 为变更后的账户序号。 */
    public void setAfterAmount(long availableAfter, long frozenAfter, long seq) {
        this.availableAfter = availableAfter;
        this.frozenAfter = frozenAfter;
        this.seq = seq;
    }

    public long eventId() {
        return eventId;
    }

    public String requestId() {
        return requestId;
    }

    public long userId() {
        return userId;
    }

    public String currency() {
        return currency;
    }

    public FundsLogType logType() {
        return logType;
    }

    public long amount() {
        return amount;
    }

    public long availableBefore() {
        return availableBefore;
    }

    public long availableAfter() {
        return availableAfter;
    }

    public long frozenBefore() {
        return frozenBefore;
    }

    public long frozenAfter() {
        return frozenAfter;
    }

    public long seq() {
        return seq;
    }

    public Instant occurredAt() {
        return occurredAt;
    }
}
