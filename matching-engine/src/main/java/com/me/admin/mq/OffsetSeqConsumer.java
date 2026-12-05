package com.me.admin.mq;

import com.me.account.dto.AccountOffsetSeq;
import com.me.account.dto.AccountOffsetSeqBatch;
import com.me.account.service.AccountSeqWatermarks;
import com.me.admin.entity.OffsetSeqWatermark;
import com.me.admin.service.OffsetSeqArchiveService;
import com.me.order.dto.OrderOffsetSeq;
import com.me.order.dto.OrderOffsetSeqBatch;
import com.me.order.service.OrderSeqWatermarks;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

/**
 * 消费 order / account 两条 offset-seq 审计序列，把每个 poll 批次的最后一条记录写入
 * MySQL {@code tb_offset_seq}（按 module 覆盖）。
 *
 * <p>topic 使用固定 key {@code batch}，同一模块的全部记录落同一分区；poll 返回的记录
 * 按 offset 递增，因此批次最后一条就是触发本次水位快照的记录。批次内其余记录只用于
 * 推进消费 offset，不落库，避免每条输入映射都产生一次 MySQL 写。
 *
 * <p>写入内容包括：
 * <ul>
 *   <li>记录自身信息：topic / 分区 / offset、entryCount；</li>
 *   <li>该模块当前全部序列号水位：{@code op_seq}（orderSeq / accountSeq）、order 行
 *       的四条链路序号、account 行的 flowId 与六条链路序号；不适用于当前模块的列
 *       保持 0。</li>
 * </ul>
 *
 * <p>{@code op_seq} 与各链路水位取归档时模块内存中的当前值，而不是这条记录的
 * 最后一条映射序号：offset-seq 只负责触发一次水位快照，避免消费落后时表里的水位
 * 长期落在模块实际进度之后。
 */
@Component
public class OffsetSeqConsumer {

    static final String ORDER_MODULE = "order";
    static final String ACCOUNT_MODULE = "account";

    private final OffsetSeqArchiveService archiveService;
    private final OrderSeqWatermarks orderSeqWatermarks;
    private final AccountSeqWatermarks accountSeqWatermarks;

    public OffsetSeqConsumer(OffsetSeqArchiveService archiveService,
                             OrderSeqWatermarks orderSeqWatermarks,
                             AccountSeqWatermarks accountSeqWatermarks) {
        this.archiveService = archiveService;
        this.orderSeqWatermarks = orderSeqWatermarks;
        this.accountSeqWatermarks = accountSeqWatermarks;
    }

    public void onOrderOffsetSeq(List<ConsumerRecord<String, OrderOffsetSeqBatch>> records) {
        for (int index = records.size() - 1; index >= 0; index--) {
            ConsumerRecord<String, OrderOffsetSeqBatch> record = records.get(index);
            List<OrderOffsetSeq> entries = record.value() == null
                    ? List.of()
                    : record.value().getMsgList();
            if (entries.isEmpty()) {
                continue;
            }
            OffsetSeqWatermark watermark = base(ORDER_MODULE, record.topic(),
                    record.partition(), record.offset(), orderSeqWatermarks.opSeq(),
                    entries.size());
            watermark.setSendFreezeSeq(orderSeqWatermarks.sendFreezeSeq());
            watermark.setRecvFreezeAckSeq(orderSeqWatermarks.recvFreezeAckSeq());
            watermark.setSendSettleSeq(orderSeqWatermarks.sendSettleSeq());
            watermark.setRecvSettleAckSeq(orderSeqWatermarks.recvSettleAckSeq());
            archiveService.archive(watermark);
            return;
        }
    }

    public void onAccountOffsetSeq(List<ConsumerRecord<String, AccountOffsetSeqBatch>> records) {
        for (int index = records.size() - 1; index >= 0; index--) {
            ConsumerRecord<String, AccountOffsetSeqBatch> record = records.get(index);
            List<AccountOffsetSeq> entries = record.value() == null
                    ? List.of()
                    : record.value().getMsgList();
            if (entries.isEmpty()) {
                continue;
            }
            OffsetSeqWatermark watermark = base(ACCOUNT_MODULE, record.topic(),
                    record.partition(), record.offset(), accountSeqWatermarks.opSeq(),
                    entries.size());
            watermark.setFlowId(accountSeqWatermarks.flowId());
            watermark.setRecvDepositSeq(accountSeqWatermarks.recvDepositSeq());
            watermark.setSendDepositResultSeq(accountSeqWatermarks.sendDepositResultSeq());
            watermark.setRecvFreezeSeq(accountSeqWatermarks.recvFreezeSeq());
            watermark.setSendFreezeAckSeq(accountSeqWatermarks.sendFreezeAckSeq());
            watermark.setRecvSettleSeq(accountSeqWatermarks.recvSettleSeq());
            watermark.setSendSettleAckSeq(accountSeqWatermarks.sendSettleAckSeq());
            archiveService.archive(watermark);
            return;
        }
    }

    private static OffsetSeqWatermark base(String module, String topic, int partition,
                                           long kafkaOffset, long opSeq, int entryCount) {
        OffsetSeqWatermark watermark = new OffsetSeqWatermark();
        watermark.setModule(module);
        watermark.setTopic(topic);
        watermark.setPartitionNo(partition);
        watermark.setKafkaOffset(kafkaOffset);
        watermark.setOpSeq(opSeq);
        watermark.setEntryCount(entryCount);
        return watermark;
    }
}
