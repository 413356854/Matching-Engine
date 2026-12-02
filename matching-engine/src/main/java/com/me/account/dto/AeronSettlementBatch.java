package com.me.account.dto;

import java.util.List;

/**
 * 委托 → 账户的清算账单，经 Aeron 传输。
 *
 * <p>{@code msgList} 是原始 {@link TradeSettlementCommand}，额外携带：
 * <ul>
 *   <li>{@code linkSeq}：账户按它推进「接收委托结算序列号」，用于去重；</li>
 *   <li>{@code kafkaTopicId / kafkaPartition / kafkaOffset}：原始委托输入 Kafka
 *       record 的位置，账户生成结算回执 WAL 时原样带给序列号模块。</li>
 * </ul>
 */
public record AeronSettlementBatch(long linkSeq, String symbol,
                                   int kafkaTopicId, int kafkaPartition, long kafkaOffset,
                                   List<TradeSettlementCommand> msgList) {

    public AeronSettlementBatch {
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
