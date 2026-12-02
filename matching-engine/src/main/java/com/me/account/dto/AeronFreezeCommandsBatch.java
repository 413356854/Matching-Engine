package com.me.account.dto;

import java.util.List;

/**
 * 委托 → 账户的冻结账单，经 Aeron 传输。
 *
 * <p>{@code msgList} 是原始 {@link FundsCommand}（{@code logType=ORDER_FREEZE}），额外携带：
 * <ul>
 *   <li>{@code linkSeq}：账户按它推进「接收委托冻结序列号」，用于去重；</li>
 *   <li>{@code kafkaTopicId / kafkaPartition / kafkaOffset}：原始委托输入 Kafka
 *       record 的位置，账户生成回执 WAL 时原样带给序列号模块。</li>
 * </ul>
 * 一条消息对应委托侧一个 Kafka 输入 record 产生的全部冻结命令，按 symbol 保序。
 */
public record AeronFreezeCommandsBatch(long linkSeq, String symbol,
                                       int kafkaTopicId, int kafkaPartition, long kafkaOffset,
                                       List<FundsCommand> msgList) {

    public AeronFreezeCommandsBatch {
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
