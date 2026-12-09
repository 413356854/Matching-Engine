package com.me.admin.mq;

import com.me.account.dto.AccountOffsetSeq;
import com.me.account.dto.AccountOffsetSeqBatch;
import com.me.admin.entity.OffsetSeqWatermark;
import com.me.admin.service.OffsetSeqArchiveService;
import com.me.admin.service.OffsetSeqWatermarkView;
import com.me.kafka.OrderInputOffsets;
import com.me.order.dto.OrderOffsetSeq;
import com.me.order.dto.OrderOffsetSeqBatch;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

/**
 * 消费 order / account 两条 offset-seq 审计序列，把每个 poll 批次的最后一条有效记录写入
 * MySQL {@code tb_offset_seq}（按 module 覆盖）。
 *
 * <p>topic 使用固定 key {@code batch}，同一模块的全部记录落同一分区；poll 返回的记录
 * 按 offset 递增，因此批次最后一条就是触发本次水位快照的记录。批次内其余记录只用于
 * 推进消费 offset，不落库，避免每条输入映射都产生一次 MySQL 写。
 *
 * <p>行内只记录这条 offset-seq 记录自身的信息：topic / 分区 / offset、记录内最后一条
 * 映射的 {@code op_seq}（orderSeq / accountSeq），以及 order 行的输入分区累计 offset。
 * 链路序号水位由快照 payload 记录与恢复，不在本表。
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

    public OffsetSeqConsumer(OffsetSeqArchiveService archiveService) {
        this.archiveService = archiveService;
    }

    public void onOrderOffsetSeq(List<ConsumerRecord<String, OrderOffsetSeqBatch>> records) {
        if (records == null || records.isEmpty()) {
            return;
        }
        // 只有有效映射记录才推进 row 的覆盖游标；trailing 空记录不落库。
        // op_seq 取记录内最后一条映射，保证 row 反映 offset-seq topic 的消费内容，
        // 而不是消费时模块已经跑到哪里。
        ConsumerRecord<String, OrderOffsetSeqBatch> lastNonEmpty = null;
        long lastOpSeq = 0L;
        for (ConsumerRecord<String, OrderOffsetSeqBatch> record : records) {
            if (!isNonEmpty(record)) {
                continue;
            }
            long recordOpSeq = lastOrderSeq(record.value().getMsgList());
            if (recordOpSeq <= 0L) {
                continue;
            }
            lastNonEmpty = record;
            lastOpSeq = recordOpSeq;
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
                lastNonEmpty.partition(), kafkaOffset, lastOpSeq);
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

    /** 记录内最后一条非空映射的 orderSeq；没有有效映射时返回 0。 */
    private static long lastOrderSeq(List<OrderOffsetSeq> entries) {
        for (int index = entries.size() - 1; index >= 0; index--) {
            OrderOffsetSeq entry = entries.get(index);
            if (entry != null) {
                return entry.orderSeq();
            }
        }
        return 0L;
    }

    /** 记录内最后一条非空映射的 accountSeq；没有有效映射时返回 0。 */
    private static long lastAccountSeq(List<AccountOffsetSeq> entries) {
        for (int index = entries.size() - 1; index >= 0; index--) {
            AccountOffsetSeq entry = entries.get(index);
            if (entry != null) {
                return entry.accountSeq();
            }
        }
        return 0L;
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
            long recordOpSeq = lastAccountSeq(entries);
            if (recordOpSeq <= 0L) {
                continue;
            }
            OffsetSeqWatermark watermark = base(ACCOUNT_MODULE, record.topic(),
                    record.partition(), record.offset(), recordOpSeq);
            archiveService.archive(watermark);
            return;
        }
    }

    private static OffsetSeqWatermark base(String module, String topic, int partition,
                                           long kafkaOffset, long opSeq) {
        OffsetSeqWatermark watermark = new OffsetSeqWatermark();
        watermark.setModule(module);
        watermark.setTopic(topic);
        watermark.setPartitionNo(partition);
        watermark.setKafkaOffset(kafkaOffset);
        watermark.setOpSeq(opSeq);
        return watermark;
    }
}
