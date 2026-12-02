package com.me.recovery;

import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.account.service.AccountOperationService;
import com.me.account.service.AccountSeqWatermarks;
import com.me.aeron.AeronCodec;
import com.me.aeron.SeqWatermarkClient;
import com.me.kafka.BatchOutput;
import com.me.kafka.KafkaClientFactory;
import com.me.kafka.KafkaClientProperties;
import com.me.kafka.TopicIds;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.WalOutput;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.shared.order.OrderCommandBatch;
import com.me.snapshot.SnapshotRecoveryProperties;
import com.me.snapshot.recovery.ReplayInputFetcher;
import com.me.snapshot.recovery.ReplayMapping;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * 模块重启后从序列号模块回放序列记录。
 *
 * <p>本服务属于委托 / 账户业务侧（启动恢复组件），不是序列号模块的一部分：
 * 只通过 {@link SeqWatermarkClient} 的 Aeron 请求/响应读取 WAL，序列号模块不感知、
 * 不回调、不调度任何业务模块。
 *
 * <p>快照恢复（phase 10）只负责把内存恢复到快照切点；本服务（phase 70）再从序列号模块
 * 读取 WAL，把快照之后的输入补上：
 * <ul>
 *   <li>委托：自己的 FREEZE 记录 → 按 inputRef 取 Kafka 命令原记录，重执行；</li>
 *   <li>委托：WAL 中 inputRef=Peer(ACCOUNT/FREEZE_ACK) 的输入记录 → 用 LOOKUP 取账户
 *       回执并重执行；</li>
 *   <li>账户：读取委托 WAL 中的 FREEZE / SETTLE 记录（即账户的输入账单），按链路序回放。</li>
 * </ul>
 *
 * <p>回放一律使用 {@link BatchOutput#discard(String)}：只改内存与 seq，不发送任何
 * Aeron / Kafka 出站。处理顺序：先回放委托 Kafka 命令，再回放冻结回执。撮合只对 PAID
 * 委托生效，而 PAID 顺序就是回执顺序，因此该顺序与原始交错执行的结果一致。
 *
 * <p>phase=70：晚于 media driver / 水位客户端 / 快照恢复（10、55、56），早于 Kafka
 * 消费者（100）。回放失败直接阻止启动，避免 consumer 在未恢复状态上继续消费。
 */
@Component
@ConditionalOnExpression("${app.kafka.enabled:true} and ${app.seq-receiver.replay-on-start:true}")
public final class SeqModuleReplayService implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SeqModuleReplayService.class);

    private static final int READ_MAX_BYTES = 256 * 1024;
    private static final int READ_MAX_RECORDS = 1_000;

    private final SeqWatermarkClient seqClient;
    private final OrderOperationService orderOperationService;
    private final AccountOperationService accountOperationService;
    private final OrderSeqWatermarks orderSeqWatermarks;
    private final AccountSeqWatermarks accountSeqWatermarks;
    private final AeronCodec codec;
    private final KafkaClientFactory clientFactory;
    private final KafkaClientProperties kafkaProperties;
    private final SnapshotRecoveryProperties recoveryProperties;
    private final String orderCommandTopic;

    private volatile boolean running;

    public SeqModuleReplayService(
            SeqWatermarkClient seqClient,
            OrderOperationService orderOperationService,
            AccountOperationService accountOperationService,
            OrderSeqWatermarks orderSeqWatermarks,
            AccountSeqWatermarks accountSeqWatermarks,
            AeronCodec codec,
            KafkaClientFactory clientFactory,
            KafkaClientProperties kafkaProperties,
            SnapshotRecoveryProperties recoveryProperties) {
        this.seqClient = seqClient;
        this.orderOperationService = orderOperationService;
        this.accountOperationService = accountOperationService;
        this.orderSeqWatermarks = orderSeqWatermarks;
        this.accountSeqWatermarks = accountSeqWatermarks;
        this.codec = codec;
        this.clientFactory = clientFactory;
        this.kafkaProperties = kafkaProperties;
        this.recoveryProperties = recoveryProperties;
        this.orderCommandTopic = kafkaProperties.topics().get("order-commands");
        if (orderCommandTopic == null || orderCommandTopic.isBlank()) {
            throw new IllegalStateException("missing app.kafka.topics.order-commands");
        }
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        try {
            replay();
            running = true;
        } catch (RuntimeException e) {
            log.error("sequence-module replay failed", e);
            throw new IllegalStateException("sequence-module replay failed", e);
        }
    }

    private void replay() {
        List<WalRecord> orderRecords = readRecords(ModuleId.ORDER);
        List<WalRecord> accountRecords = readRecords(ModuleId.ACCOUNT);
        if (orderRecords.isEmpty() && accountRecords.isEmpty()) {
            return;
        }
        ReplayInputFetcher inputFetcher =
                new ReplayInputFetcher(clientFactory, kafkaProperties, recoveryProperties);
        try {
            for (WalRecord record : orderRecords) {
                if (record.linkType() == LinkType.FREEZE.id()) {
                    replayOrderCommand(inputFetcher, record);
                }
            }
            replayOrderAcks(accountRecords);
            replayAccountInputs(orderRecords);
            restoreWatermarks(orderRecords, accountRecords);
        } finally {
            inputFetcher.close();
        }
    }

    private void replayOrderCommand(ReplayInputFetcher inputFetcher, WalRecord record) {
        if (!(record.inputRef() instanceof KafkaInputRef ref)) {
            throw new IllegalStateException("order FREEZE record has non-Kafka input: opSeq="
                    + record.opSeq());
        }
        int expectedTopicId = TopicIds.topicId(orderCommandTopic);
        if (ref.topicId() != expectedTopicId) {
            throw new IllegalStateException("unexpected order command topic id: " + ref.topicId()
                    + ", expected " + expectedTopicId);
        }
        List<ConsumerRecord<String, ?>> fetched = inputFetcher.fetch(orderCommandTopic,
                List.of(new ReplayMapping(orderCommandTopic, ref.partition(), ref.offset(),
                        record.opSeq())));
        if (fetched.size() != 1) {
            throw new IllegalStateException("failed to fetch order command: topic="
                    + orderCommandTopic + ", partition=" + ref.partition()
                    + ", offset=" + ref.offset());
        }
        @SuppressWarnings("unchecked")
        ConsumerRecord<String, OrderCommandBatch> command =
                (ConsumerRecord<String, OrderCommandBatch>) fetched.get(0);
        orderOperationService.executeCommands(List.of(command),
                BatchOutput.discard("seq-replay-order-command"));
    }

    private void replayOrderAcks(List<WalRecord> accountRecords) {
        for (WalRecord record : accountRecords) {
            if (record.linkType() != LinkType.FREEZE_ACK.id()) {
                continue;
            }
            if (record.linkSeq() <= orderSeqWatermarks.recvFreezeAckSeq()) {
                continue;
            }
            AeronFreezeResultBatch batch =
                    codec.decodeFreezeResultBatch(aeronPayload(record));
            orderOperationService.executeFreezeResults(batch,
                    BatchOutput.discard("seq-replay-order-ack"));
        }
    }

    private void replayAccountInputs(List<WalRecord> orderRecords) {
        for (WalRecord record : orderRecords) {
            if (record.linkType() == LinkType.FREEZE.id()) {
                if (record.linkSeq() <= accountSeqWatermarks.recvFreezeSeq()) {
                    continue;
                }
                AeronFreezeCommandsBatch batch =
                        codec.decodeFreezeBatch(aeronPayload(record));
                accountOperationService.executeFreezeCommands(batch,
                        BatchOutput.discard("seq-replay-account-freeze"));
            } else if (record.linkType() == LinkType.SETTLE.id()) {
                if (record.linkSeq() <= accountSeqWatermarks.recvSettleSeq()) {
                    continue;
                }
                AeronSettlementBatch batch =
                        codec.decodeSettlementBatch(aeronPayload(record));
                accountOperationService.executeSettlements(batch,
                        BatchOutput.discard("seq-replay-account-settle"));
            }
        }
    }

    private void restoreWatermarks(List<WalRecord> orderRecords,
                                   List<WalRecord> accountRecords) {
        long maxOpSeq = 0;
        long maxFreezeLink = 0;
        long maxSettleLink = 0;
        for (WalRecord record : orderRecords) {
            maxOpSeq = Math.max(maxOpSeq, record.opSeq());
            if (record.linkType() == LinkType.FREEZE.id()) {
                maxFreezeLink = Math.max(maxFreezeLink, record.linkSeq());
            } else if (record.linkType() == LinkType.SETTLE.id()) {
                maxSettleLink = Math.max(maxSettleLink, record.linkSeq());
            }
        }
        long maxAckLink = 0;
        long accountMaxOpSeq = 0;
        for (WalRecord record : accountRecords) {
            accountMaxOpSeq = Math.max(accountMaxOpSeq, record.opSeq());
            if (record.linkType() == LinkType.FREEZE_ACK.id()) {
                maxAckLink = Math.max(maxAckLink, record.linkSeq());
            }
        }

        long orderSeq = Math.max(orderOperationService.currentSeq(), maxOpSeq);
        orderOperationService.restoreSeq(orderSeq);
        orderSeqWatermarks.restoreSendFreezeSeq(maxFreezeLink);
        orderSeqWatermarks.restoreSendSettleSeq(maxSettleLink);
        orderSeqWatermarks.restoreRecvFreezeAckSeq(maxAckLink);

        long accountSeq = Math.max(accountOperationService.currentSeq(),
                Math.max(accountMaxOpSeq, seqClient.maxOpSeq(ModuleId.ACCOUNT)));
        accountOperationService.restoreSeq(accountSeq);
        accountSeqWatermarks.restoreSendFreezeAckSeq(maxAckLink);
        accountSeqWatermarks.restoreRecvFreezeSeq(maxFreezeLink);
        accountSeqWatermarks.restoreRecvSettleSeq(maxSettleLink);
        // 强对标：settle 没有真实回执，但 sendSettleAckSeq 必须与 recvSettleSeq 同号
        // 推进；回放已把 maxSettleLink 之前的所有清算输入重新应用，这里对齐发送号。
        accountSeqWatermarks.restoreSendSettleAckSeq(maxSettleLink);
    }

    private List<WalRecord> readRecords(ModuleId module) {
        List<byte[]> raw = seqClient.readRaw(module, 0, READ_MAX_BYTES, READ_MAX_RECORDS);
        List<WalRecord> records = new ArrayList<>(raw.size());
        for (byte[] bytes : raw) {
            records.add(WalRecordCodec.decode(bytes));
        }
        return records;
    }

    private static byte[] aeronPayload(WalRecord record) {
        for (WalOutput output : record.outputs()) {
            if (output instanceof AeronWalOutput aeron) {
                return aeron.payload();
            }
        }
        throw new IllegalStateException("record has no aeron output: module=" + record.module()
                + ", opSeq=" + record.opSeq());
    }

    @Override
    public void stop() {
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 70;
    }
}
