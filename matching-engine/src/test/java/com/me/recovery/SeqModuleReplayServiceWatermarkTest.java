package com.me.recovery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import com.me.account.service.AccountOperationService;
import com.me.account.service.AccountSeqWatermarks;
import com.me.aeron.AeronCodec;
import com.me.aeron.SeqWatermarkClient;
import com.me.kafka.KafkaClientFactory;
import com.me.kafka.KafkaClientProperties;
import com.me.kafka.ModuleCommitPipeline;
import com.me.kafka.TopicIds;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalRecord;
import com.me.seq.service.SeqQueueService;
import com.me.shared.order.OrderCommandBatch;
import com.me.snapshot.SnapshotRecoveryProperties;
import com.me.snapshot.recovery.ReplayBaseline;
import com.me.snapshot.recovery.ReplayInputFetcher;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * 回放内水位推进：发送链路计数器按 WAL 记录头里的 linkSeq 推进，快照值就是基线，
 * 不存在“回放后取 WAL 最大值回写”的后置恢复。
 */
@ExtendWith(MockitoExtension.class)
class SeqModuleReplayServiceWatermarkTest {

    private static final String COMMANDS_TOPIC = "me.order.commands-batch";

    @Mock
    private SeqWatermarkClient seqClient;
    @Mock
    private OrderOperationService orderOperationService;
    @Mock
    private AccountOperationService accountOperationService;
    @Mock
    private AeronCodec codec;
    @Mock
    private KafkaClientFactory clientFactory;
    @Mock
    private KafkaClientProperties kafkaProperties;
    @Mock
    private SnapshotRecoveryProperties recoveryProperties;
    @Mock
    private SeqQueueService seqQueueService;
    @Mock
    private OrderInputOffsetRecovery orderInputOffsetRecovery;
    @Mock
    private ModuleCommitPipeline orderCommitPipeline;
    @Mock
    private ModuleCommitPipeline accountCommitPipeline;
    @Mock
    private ReplayInputFetcher inputFetcher;

    private final OrderSeqWatermarks orderSeqWatermarks = new OrderSeqWatermarks();
    private final AccountSeqWatermarks accountSeqWatermarks = new AccountSeqWatermarks();

    private SeqModuleReplayService service;

    @BeforeEach
    void setUp() {
        when(kafkaProperties.topics()).thenReturn(Map.of(
                "order-commands", COMMANDS_TOPIC,
                "order-cancels", "me.order.cancels-batch"));
        service = new SeqModuleReplayService(
                seqClient,
                orderOperationService,
                accountOperationService,
                orderSeqWatermarks,
                accountSeqWatermarks,
                codec,
                clientFactory,
                kafkaProperties,
                recoveryProperties,
                new ReplayBaseline(),
                seqQueueService,
                orderInputOffsetRecovery,
                orderCommitPipeline,
                accountCommitPipeline);
    }

    @Test
    void advancesSendWatermarksFromWalRecords() {
        when(orderOperationService.currentSeq()).thenReturn(0L, 1L, 1L, 2L);
        stubKafkaInput();
        List<WalRecord> records = List.of(
                freezeRecord(1, 5),
                freezeRecord(2, 3));

        service.replayOrder(records, Map.of(), new HashSet<>(), inputFetcher);

        // 第二条 linkSeq=3 小于第一条 5：推进只增不减。
        assertEquals(5, orderSeqWatermarks.sendFreezeSeq());
    }

    @Test
    void keepsSnapshotSendWatermarkWhenNoPostSnapshotRecords() {
        // 快照切点水位，WAL 里没有后续 freeze / settle。
        orderSeqWatermarks.restoreSendFreezeSeq(5);
        orderSeqWatermarks.restoreSendSettleSeq(3);

        service.replayOrder(List.of(), Map.of(), new HashSet<>(), inputFetcher);

        assertEquals(5, orderSeqWatermarks.sendFreezeSeq());
        assertEquals(3, orderSeqWatermarks.sendSettleSeq());
    }

    private void stubKafkaInput() {
        ConsumerRecord<String, OrderCommandBatch> record = new ConsumerRecord<>(
                COMMANDS_TOPIC, 0, 0L, "BTC-USDT", new OrderCommandBatch(List.of()));
        List<ConsumerRecord<String, ?>> fetched = new ArrayList<>();
        fetched.add(record);
        when(inputFetcher.fetch(eq(COMMANDS_TOPIC), anyList())).thenReturn(fetched);
    }

    private static WalRecord freezeRecord(long opSeq, long linkSeq) {
        return new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.FREEZE.id(), opSeq, linkSeq, 0, new KafkaInputRef(TopicIds.topicId(COMMANDS_TOPIC), 0, 0L), List.of(new AeronWalOutput(2002, linkSeq, 0, 1, new byte[]{1, 2, 3})));
    }
}
