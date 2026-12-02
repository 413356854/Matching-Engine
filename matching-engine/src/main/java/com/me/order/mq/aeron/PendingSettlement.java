package com.me.order.mq.aeron;

import com.me.account.dto.TradeSettlementCommand;
import java.util.List;

/**
 * 清算账单的待编码载体。
 *
 * <p>{@code settleSeqLock} 内只分配 linkSeq 并按分配顺序入队；Fory 账单、WAL 帧和
 * 2004 帧的编码下沉到单线程 {@link OrderSettlementOfferSender} 执行，避免多个 ack
 * handler 在全局锁内做编码而互相等待。
 *
 * @param source        FREEZE_ACK：冻结回执驱动（PeerInputRef）；CANCEL：撤单驱动
 *                      （KafkaInputRef）
 * @param opSeq         操作委托序列号
 * @param ackLinkSeq    冻结回执的对标序列号；CANCEL 时为 0
 * @param symbol        清算账单 symbol
 * @param settleLinkSeq 发送账户结算序列号
 * @param kafkaTopicId  原始输入的 topic id
 * @param kafkaPartition 原始输入的分区
 * @param kafkaOffset   原始输入的 offset
 * @param commands      清算命令；入队后不再修改
 */
public record PendingSettlement(Source source, long opSeq, long ackLinkSeq, String symbol,
                                long settleLinkSeq, int kafkaTopicId, int kafkaPartition,
                                long kafkaOffset, List<TradeSettlementCommand> commands) {

    public enum Source {
        FREEZE_ACK,
        CANCEL
    }

    public PendingSettlement {
        commands = commands == null ? List.of() : List.copyOf(commands);
    }
}
