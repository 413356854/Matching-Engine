package com.me.admin.mq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.me.account.dto.AccountOffsetSeq;
import com.me.account.dto.AccountOffsetSeqBatch;
import com.me.admin.entity.OffsetSeqWatermark;
import com.me.admin.service.OffsetSeqArchiveService;
import com.me.order.dto.OrderOffsetSeq;
import com.me.order.dto.OrderOffsetSeqBatch;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * offset-seq 水位消费者：每个 poll 批次只取最后一条有效记录落库，{@code op_seq} 取
 * 记录内最后一条映射。
 */
class OffsetSeqConsumerTest {

    private final OffsetSeqArchiveService archiveService = mock(OffsetSeqArchiveService.class);
    private final OffsetSeqConsumer consumer = new OffsetSeqConsumer(archiveService);

    @Test
    void orderOffsetSeqArchivesOnlyLastRecord() {
        List<ConsumerRecord<String, OrderOffsetSeqBatch>> records = List.of(
                record("me.order.offset-seq-batch", 5, 10L, new OrderOffsetSeqBatch(List.of(
                        new OrderOffsetSeq("me.order.commands-batch", 1, 100L, 7L),
                        new OrderOffsetSeq("me.order.commands-batch", 1, 101L, 8L)))),
                record("me.order.offset-seq-batch", 5, 11L, new OrderOffsetSeqBatch(List.of(
                        new OrderOffsetSeq("me.order.cancels-batch", 2, 200L, 9L),
                        new OrderOffsetSeq("me.order.cancels-batch", 2, 201L, 10L)))));

        consumer.onOrderOffsetSeq(records);

        OffsetSeqWatermark row = captureArchived();
        assertEquals(OffsetSeqConsumer.ORDER_MODULE, row.getModule());
        assertEquals("me.order.offset-seq-batch", row.getTopic());
        assertEquals(5, row.getPartitionNo().intValue());
        assertEquals(11L, row.getKafkaOffset());
        // 最后一条记录内最后一条映射的 orderSeq，而不是模块当前水位。
        assertEquals(10L, row.getOpSeq());
        // 输入分区 offset 仍聚合整个 poll 批次。
        assertNotNull(row.getPartitionOffsetsJson());
        assertTrue(row.getPartitionOffsetsJson().contains("me.order.commands-batch"));
        assertTrue(row.getPartitionOffsetsJson().contains("me.order.cancels-batch"));
    }

    @Test
    void accountOffsetSeqArchivesLastMapping() {
        List<ConsumerRecord<String, AccountOffsetSeqBatch>> records = List.of(
                record("me.account.offset-seq-batch", 2, 20L, new AccountOffsetSeqBatch(List.of(
                        AccountOffsetSeq.aeron(21L, 11L)))),
                record("me.account.offset-seq-batch", 2, 21L, new AccountOffsetSeqBatch(List.of(
                        AccountOffsetSeq.aeron(22L, 12L),
                        AccountOffsetSeq.aeron(23L, 13L)))));

        consumer.onAccountOffsetSeq(records);

        OffsetSeqWatermark row = captureArchived();
        assertEquals(OffsetSeqConsumer.ACCOUNT_MODULE, row.getModule());
        assertEquals("me.account.offset-seq-batch", row.getTopic());
        assertEquals(2, row.getPartitionNo().intValue());
        assertEquals(21L, row.getKafkaOffset());
        // 23 = 最后一条记录内最后一条映射的 accountSeq。
        assertEquals(23L, row.getOpSeq());
    }

    @Test
    void skipsTrailingEmptyRecords() {
        List<ConsumerRecord<String, OrderOffsetSeqBatch>> records = List.of(
                record("me.order.offset-seq-batch", 0, 30L, new OrderOffsetSeqBatch(List.of(
                        new OrderOffsetSeq("me.order.commands-batch", 0, 400L, 41L)))),
                record("me.order.offset-seq-batch", 0, 31L, null),
                record("me.order.offset-seq-batch", 0, 32L, new OrderOffsetSeqBatch(List.of())));

        consumer.onOrderOffsetSeq(records);

        OffsetSeqWatermark row = captureArchived();
        assertEquals(0, row.getPartitionNo().intValue());
        assertEquals(30L, row.getKafkaOffset());
        assertEquals(41L, row.getOpSeq());
    }

    @Test
    void emptyBatchDoesNotWrite() {
        consumer.onOrderOffsetSeq(List.of());
        consumer.onAccountOffsetSeq(List.of());

        verifyNoInteractions(archiveService);
    }

    private OffsetSeqWatermark captureArchived() {
        ArgumentCaptor<OffsetSeqWatermark> captor =
                ArgumentCaptor.forClass(OffsetSeqWatermark.class);
        verify(archiveService).archive(captor.capture());
        return captor.getValue();
    }

    private static <T> ConsumerRecord<String, T> record(String topic, int partition,
                                                        long offset, T value) {
        return new ConsumerRecord<>(topic, partition, offset, "batch", value);
    }
}
