package com.exchange.common.history;

/**
 * 历史事件数据载体：Order/Account 与 history 模块之间的批次元素，也用作历史写入器
 * Disruptor 的预分配槽位。批次中的对象由生产方交出所有权，接收方同步消费，不得长期持有。
 */
public final class HistoryEvent {

    public static final byte TRADE = 1;
    public static final byte ORDER = 2;
    public static final byte REJECT = 3;
    public static final byte FUNDS = 4;
    public static final byte FLUSH = 5;

    public byte kind;

    /** 历史行唯一序号（资金流水幂等键；其他表用于排查）。 */
    public long eventId;

    /** 指定时间戳（微秒）。 */
    public long tsMicros;

    public long updatedAtMicros;
    public long orderId;
    public long userId;
    public long tradeId;
    public long takerOrderId;
    public long makerOrderId;
    public long price;
    public long quantity;
    public long amount;
    public long filledQuantity;
    public long remainingQuantity;
    public long availableAfter;
    public long frozenAfter;
    public int symbolId;
    public int accountId;
    public byte side;
    public byte status;
    public byte reason;
    public byte op;
    public byte takerSide;
}
