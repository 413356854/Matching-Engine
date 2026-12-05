package com.me.admin.mq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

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
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** offset-seq 水位消费者：每个 poll 批次只取最后一条有效记录落库，并带上模块全部水位。 */
class OffsetSeqConsumerTest {

    private final OffsetSeqArchiveService archiveService = mock(OffsetSeqArchiveService.class);
    private final OrderSeqWatermarks orderWatermarks = new OrderSeqWatermarks();
    private final AccountSeqWatermarks accountWatermarks = new AccountSeqWatermarks();
    private final OffsetSeqConsumer consumer =
            new OffsetSeqConsumer(archiveService, orderWatermarks, accountWatermarks);

    @Test
    void orderOffsetSeqArchivesOnlyLastRecordAndOrderWatermarks() {
        orderWatermarks.restoreOpSeq(100);
        orderWatermarks.restoreSendFreezeSeq(5);
        orderWatermarks.restoreRecvFreezeAckSeq(4);
        orderWatermarks.restoreSendSettleSeq(3);
        orderWatermarks.restoreRecvSettleAckSeq(2);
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
        // op_seq 取模块当前水位，而不是记录内最后一条映射的 10。
        assertEquals(100L, row.getOpSeq());
        assertEquals(2, row.getEntryCount().intValue());
        assertEquals(5L, row.getSendFreezeSeq());
        assertEquals(4L, row.getRecvFreezeAckSeq());
        assertEquals(3L, row.getSendSettleSeq());
        assertEquals(2L, row.getRecvSettleAckSeq());
        // account 专属水位保持 0。
        assertEquals(0L, row.getFlowId());
        assertEquals(0L, row.getRecvDepositSeq());
        assertEquals(0L, row.getSendDepositResultSeq());
        assertEquals(0L, row.getRecvFreezeSeq());
        assertEquals(0L, row.getSendFreezeAckSeq());
        assertEquals(0L, row.getRecvSettleSeq());
        assertEquals(0L, row.getSendSettleAckSeq());
    }

    @Test
    void accountOffsetSeqRecordsAeronSeqAndAllWatermarks() {
        accountWatermarks.restoreOpSeq(200);
        accountWatermarks.restoreFlowId(7);
        accountWatermarks.restoreRecvDepositSeq(1);
        accountWatermarks.restoreSendDepositResultSeq(1);
        accountWatermarks.restoreRecvFreezeSeq(11);
        accountWatermarks.restoreSendFreezeAckSeq(11);
        accountWatermarks.restoreRecvSettleSeq(12);
        accountWatermarks.restoreSendSettleAckSeq(12);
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
        // op_seq 取模块当前水位，而不是记录内最后一条映射的 23。
        assertEquals(200L, row.getOpSeq());
        assertEquals(2, row.getEntryCount().intValue());
        assertEquals(7L, row.getFlowId());
        assertEquals(1L, row.getRecvDepositSeq());
        assertEquals(1L, row.getSendDepositResultSeq());
        assertEquals(11L, row.getRecvFreezeSeq());
        assertEquals(11L, row.getSendFreezeAckSeq());
        assertEquals(12L, row.getRecvSettleSeq());
        assertEquals(12L, row.getSendSettleAckSeq());
        // order 专属水位保持 0。
        assertEquals(0L, row.getSendFreezeSeq());
        assertEquals(0L, row.getRecvFreezeAckSeq());
        assertEquals(0L, row.getSendSettleSeq());
        assertEquals(0L, row.getRecvSettleAckSeq());
    }

    @Test
    void skipsTrailingEmptyRecords() {
        orderWatermarks.restoreOpSeq(41);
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
        assertEquals(1, row.getEntryCount().intValue());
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
