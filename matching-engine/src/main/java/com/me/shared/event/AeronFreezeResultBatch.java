package com.me.shared.event;

import java.util.List;

/**
 * 账户 → 委托的冻结回执，经 Aeron 传输。
 *
 * <p>{@code msgList} 是原始 {@link OrderFreezeResultEvent}，额外携带：
 * <ul>
 *   <li>{@code linkSeq}：委托按它推进「接收账户冻结序列号」，用于去重；</li>
 *   <li>{@code kafkaTopicId / kafkaPartition / kafkaOffset}：原始委托输入 Kafka
 *       record 的位置，委托生成清算 WAL 时原样带给序列号模块。</li>
 * </ul>
 */
public record AeronFreezeResultBatch(long linkSeq, String symbol,
                                     int kafkaTopicId, int kafkaPartition, long kafkaOffset,
                                     List<OrderFreezeResultEvent> msgList) {

    public AeronFreezeResultBatch {
        if (linkSeq < 1) {
            throw new IllegalArgumentException("linkSeq must be >= 1: " + linkSeq);
        }
        if (kafkaTopicId < 0 || kafkaPartition < 0 || kafkaOffset < 0) {
            throw new IllegalArgumentException("invalid kafka ref: topic=" + kafkaTopicId
                    + ", partition=" + kafkaPartition + ", offset=" + kafkaOffset);
        }
        symbol = symbol == null ? "" : symbol;
        msgList = msgList == null ? List.of() : List.copyOf(msgList);
    }
}
