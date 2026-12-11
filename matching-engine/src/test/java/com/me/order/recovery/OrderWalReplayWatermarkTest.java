package com.me.order.recovery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.me.aeron.AeronCodec;
import com.me.aeron.SeqWatermarkClient;
import com.me.kafka.KafkaClientFactory;
import com.me.kafka.KafkaClientProperties;
import com.me.kafka.ModuleCommitPipeline;
import com.me.kafka.OrderInputOffsets;
import com.me.kafka.TopicIds;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.OrderWalIndexEntry;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.shared.event.OrderFreezeResultEvent;
import com.me.shared.order.OrderCommandBatch;
import com.me.snapshot.SnapshotRecoveryProperties;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * ORDER WAL 索引回放：按 opSeq 分组，按 linkType 取 Kafka 记录 / 账户 FREEZE_ACK 参数。
 */
@ExtendWith(MockitoExtension.class)
class OrderWalReplayWatermarkTest {

    private static final String COMMANDS_TOPIC = "me.order.commands-batch";

    @Mock
    private SeqWatermarkClient seqClient;
    @Mock
    private OrderOperationService orderOperationService;
    @Mock
    private AeronCodec codec;
    @Mock
    private KafkaClientFactory clientFactory;
    @Mock
    private KafkaClientProperties kafkaProperties;
    @Mock
    private SnapshotRecoveryProperties recoveryProperties;
    @Mock
    private ModuleCommitPipeline orderCommitPipeline;
    @Mock
    private ReplayInputFetcher inputFetcher;

    private final OrderSeqWatermarks orderSeqWatermarks = new OrderSeqWatermarks();

    private OrderWalReplay service;

    @BeforeEach
    void setUp() {
        when(kafkaProperties.topics()).thenReturn(Map.of(
                "order-commands", COMMANDS_TOPIC,
                "order-cancels", "me.order.cancels-batch"));
        service = new OrderWalReplay(
                seqClient,
                orderOperationService,
                orderSeqWatermarks,
                codec,
                clientFactory,
                kafkaProperties,
                recoveryProperties,
                orderCommitPipeline,
                new OrderReplayBaseline());
    }

    @Test
    void leavesJournalOnlyAckForQueueBackfill() {
        Set<Long> applied = new HashSet<>();

        service.replayPage(List.of(ackEntry(1, OrderWalIndexEntry.LINK_FREEZE_ACK, 5)),
                inputFetcher, new OrderInputOffsets(), applied);

        // 只有输入 journal、没有完成记录：不能在回放里应用，留给队列回补 live 重做。
        verify(orderOperationService, never()).executeFreezeResultsOrdered(any(), any());
        verify(orderOperationService).restoreSeq(1);
        assertTrue(applied.isEmpty());
    }

    @Test
    void replaysCompletedAckGroupOnceFromFreezeAckFile() {
        long ackLinkSeq = 5L;
        byte[] payload = new byte[]{1, 2, 3};
        AeronFreezeResultBatch ackBatch = new AeronFreezeResultBatch(ackLinkSeq, "BTC-USDT",
                123, 0, 0L,
                List.of(new OrderFreezeResultEvent("freeze:1", 99L, true, null)));
        when(seqClient.readLinkRange(eq(ModuleId.ACCOUNT), eq(LinkType.FREEZE_ACK),
                eq(ackLinkSeq), eq(ackLinkSeq), anyInt(), anyInt()))
                .thenReturn(List.of(WalRecordCodec.encode(ackRecord(ackLinkSeq, payload))));
        when(codec.decodeFreezeResultBatch(payload)).thenReturn(ackBatch);
        when(orderOperationService.currentSeq()).thenReturn(0L, 1L);
        Set<Long> applied = new HashSet<>();

        service.replayPage(List.of(
                        ackEntry(1, OrderWalIndexEntry.LINK_FREEZE_ACK, ackLinkSeq),
                        ackEntry(1, OrderWalIndexEntry.LINK_FREEZE_ACK_DONE, ackLinkSeq)),
                inputFetcher, new OrderInputOffsets(), applied);

        // 同一 opSeq 的 journal + 完成记录只应用一次。
        verify(orderOperationService, times(1))
                .executeFreezeResultsOrdered(eq(ackBatch), any());
        assertEquals(Set.of(ackLinkSeq), applied);
    }

    @Test
    void replaysKafkaInputFromIndexOffset() {
        int topicId = TopicIds.topicId(COMMANDS_TOPIC);
        OrderCommandBatch commandBatch = new OrderCommandBatch(List.of());
        ConsumerRecord<String, OrderCommandBatch> record = new ConsumerRecord<>(
                COMMANDS_TOPIC, 0, 7L, "BTC-USDT", commandBatch);
        when(inputFetcher.fetch(eq(COMMANDS_TOPIC), anyList()))
                .thenReturn(List.of(record));
        when(orderOperationService.currentSeq()).thenReturn(0L, 1L);

        service.replayPage(List.of(new OrderWalIndexEntry(1,
                        OrderWalIndexEntry.LINK_KAFKA, 0L, topicId, 0, 7L)),
                inputFetcher, new OrderInputOffsets(), new HashSet<>());

        verify(orderOperationService, times(1)).executeCommands(anyList(), any());
    }

    private static OrderWalIndexEntry ackEntry(long opSeq, int linkType, long ackLinkSeq) {
        return new OrderWalIndexEntry(opSeq, linkType, ackLinkSeq, 0, 0, 0L);
    }

    private static WalRecord ackRecord(long ackLinkSeq, byte[] payload) {
        return new WalRecord(ModuleId.ACCOUNT.id(),
                RecordType.INPUT_APPLIED.id(),
                LinkType.FREEZE_ACK.id(),
                1L,
                ackLinkSeq,
                0,
                new KafkaInputRef(TopicIds.topicId(COMMANDS_TOPIC), 0, 0L),
                List.of(new AeronWalOutput(2003, ackLinkSeq, 0, 1, payload)));
    }
}
