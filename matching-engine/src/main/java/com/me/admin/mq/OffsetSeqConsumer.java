package com.me.admin.mq;

import com.me.account.dto.AccountOffsetSeq;
import com.me.account.dto.AccountOffsetSeqBatch;
import com.me.account.service.AccountSeqWatermarks;
import com.me.admin.entity.OffsetSeqWatermark;
import com.me.admin.service.OffsetSeqArchiveService;
import com.me.admin.service.OffsetSeqWatermarkView;
import com.me.kafka.OrderInputOffsets;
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

    /**
     * order 行的累计输入位点：topic → partition → 最后已应用 offset。
     *
     * <p>只由 order-offset-seq 的单 consumer 线程访问；启动时从已有 row 的 JSON 恢复。
     */
    private final OrderInputOffsets orderInputOffsets = new OrderInputOffsets();
    private boolean orderInputOffsetsLoaded;
    /** offset-seq topic 的覆盖游标（最后一条已处理记录），只增不减。 */
    private long orderLastOffsetSeqKafkaOffset = -1L;
    private int orderOffsetSeqPartition = -1;
    private String orderOffsetSeqTopic;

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
        if (records == null || records.isEmpty()) {
            return;
        }
        // 旧语义：只有非空记录才推进 row 的覆盖游标 / entryCount；trailing 空记录不落库。
        ConsumerRecord<String, OrderOffsetSeqBatch> lastNonEmpty = null;
        for (ConsumerRecord<String, OrderOffsetSeqBatch> record : records) {
            if (isNonEmpty(record)) {
                lastNonEmpty = record;
            }
        }
        if (lastNonEmpty == null) {
            return;
        }
        ensureOrderInputOffsetsLoaded();
        // JSON 必须聚合本 poll 批次所有记录的所有 entry，不能只取最后一条。
        for (ConsumerRecord<String, OrderOffsetSeqBatch> record : records) {
            if (!isNonEmpty(record)) {
                continue;
            }
            for (OrderOffsetSeq entry : record.value().getMsgList()) {
                if (entry == null) {
                    continue;
                }
                // 同一 (topic, partition) 取 max；批量内的 offset 单调递增。
                orderInputOffsets.merge(entry.topic(), entry.partition(), entry.offset());
            }
        }
        // 当前方案假定 offset-seq 固定 key=batch、只落一个分区；分区/topic 变化说明
        // 覆盖游标的语义已失效，直接失败，避免写入错误的累计 JSON。
        if (orderOffsetSeqTopic != null && !orderOffsetSeqTopic.equals(lastNonEmpty.topic())) {
            throw new IllegalStateException("offset-seq topic changed: "
                    + orderOffsetSeqTopic + " -> " + lastNonEmpty.topic());
        }
        if (orderOffsetSeqPartition >= 0
                && orderOffsetSeqPartition != lastNonEmpty.partition()) {
            throw new IllegalStateException("offset-seq partition changed: "
                    + orderOffsetSeqPartition + " -> " + lastNonEmpty.partition());
        }
        // coverage 游标只增不减：consumer 重试/重启从更早 offset 重读时不回退。
        long kafkaOffset = Math.max(orderLastOffsetSeqKafkaOffset, lastNonEmpty.offset());
        OffsetSeqWatermark watermark = base(ORDER_MODULE, lastNonEmpty.topic(),
                lastNonEmpty.partition(), kafkaOffset, orderSeqWatermarks.opSeq(),
                lastNonEmpty.value().getMsgList().size());
        watermark.setSendFreezeSeq(orderSeqWatermarks.sendFreezeSeq());
        watermark.setRecvFreezeAckSeq(orderSeqWatermarks.recvFreezeAckSeq());
        watermark.setSendSettleSeq(orderSeqWatermarks.sendSettleSeq());
        watermark.setRecvSettleAckSeq(orderSeqWatermarks.recvSettleAckSeq());
        watermark.setPartitionOffsetsJson(orderInputOffsets.toJson());
        archiveService.archive(watermark);
        orderLastOffsetSeqKafkaOffset = kafkaOffset;
        orderOffsetSeqTopic = lastNonEmpty.topic();
        orderOffsetSeqPartition = lastNonEmpty.partition();
    }

    private static boolean isNonEmpty(ConsumerRecord<String, OrderOffsetSeqBatch> record) {
        return record != null && record.value() != null
                && !record.value().getMsgList().isEmpty();
    }

    /** 首次处理 order 消息时从已有 row 恢复累计 map 与覆盖游标。 */
    private void ensureOrderInputOffsetsLoaded() {
        if (orderInputOffsetsLoaded) {
            return;
        }
        OffsetSeqWatermarkView row = archiveService.latest(ORDER_MODULE);
        if (row != null) {
            orderInputOffsets.mergeAll(OrderInputOffsets.fromJson(row.partitionOffsetsJson()));
            orderLastOffsetSeqKafkaOffset = row.kafkaOffset();
            orderOffsetSeqPartition = row.partitionNo();
            orderOffsetSeqTopic = row.topic();
        }
        orderInputOffsetsLoaded = true;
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
