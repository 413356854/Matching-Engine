package com.me.account.mq.aeron;

import com.me.aeron.AeronCodec;
import com.me.aeron.AeronMediaDriver;
import com.me.aeron.AeronProperties;
import com.me.aeron.PendingOffer;
import com.me.metrics.QueueBacklogStats;
import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.PeerInputRef;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalRecord;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.shared.event.OrderFreezeResultEvent;
import io.aeron.ConcurrentPublication;
import io.aeron.Publication;
import java.nio.ByteOrder;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * 账户 → 序列号模块 / 委托模块的冻结回执 Aeron 发布器。
 *
 * <p>一条冻结账单产生一条 WAL 记录：
 * <ul>
 *   <li>头：module=ACCOUNT、linkType=FREEZE_ACK、opSeq（操作账户序列号）、
 *       linkSeq（发送委托冻结序列号）、inputRef=Kafka（原始委托输入位置）；</li>
 *   <li>body：一个 Aeron 输出，payload 是 Fory 编码的 {@link AeronFreezeResultBatch}。</li>
 * </ul>
 *
 * <p>同一条 account seq stream 还承载「输入应用顺序」journal
 * （{@link #publishApplyOrder}，{@link RecordType#APPLY_ORDER}）：它在 dispatch 时、
 * apply 之前写入，记录 account opSeq 与输入 linkType/linkSeq 的对应关系，供快照后
 * 重放恢复 FREEZE / SETTLE 的原始执行顺序。
 *
 * <p>先发序列号模块（只发送 WAL，不等待 force），再发委托模块（执行撮合 + 清算）。
 * 两条链路都是主流程必需：未连接 / 持续背压时在发送线程内阻塞重试，
 * 直到链路恢复或运行状态停止。
 * 发送顺序由 {@code AccountOperationServiceImpl.offerAck} 在释放 accountLock 后执行，
 * 发布器只提供 {@link #offerSeqFrame} / {@link #offerAckFrame} 两个传输方法。
 *
 * <p>线上格式都是 4 字节大端长度前缀 + 负载：
 * <ul>
 *   <li>account seq stream（默认 2007）：{@code WalRecordCodec} 编码的 WAL 记录字节；</li>
 *   <li>freeze ack stream（默认 2003）：Fory 编码的 {@link AeronFreezeResultBatch}。</li>
 * </ul>
 *
 * <p>phase=56：晚于 media driver（55），早于委托侧 Aeron 回执消费者与 Kafka 消费者。
 */
@Component
public final class AccountFreezeAckAeronPublisher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(AccountFreezeAckAeronPublisher.class);

    private static final long RETRY_PARK_NANOS = 100_000L;
    /** 流控窗口已满（BACK_PRESSURED）时的重试间隔。 */
    private static final long BACK_PRESSURED_PARK_NANOS =
            TimeUnit.MILLISECONDS.toNanos(10);

    private final AeronMediaDriver mediaDriver;
    private final AeronProperties properties;
    private final AeronCodec codec;
    private final QueueBacklogStats queues;
    private final ThreadLocal<ExpandableArrayBuffer> buffers =
            ThreadLocal.withInitial(() -> new ExpandableArrayBuffer(4096));

    private volatile ConcurrentPublication seqPublication;
    private volatile ConcurrentPublication ackPublication;
    private volatile boolean running;

    public AccountFreezeAckAeronPublisher(AeronMediaDriver mediaDriver,
                                          AeronProperties properties,
                                          AeronCodec codec,
                                          QueueBacklogStats queues) {
        this.mediaDriver = mediaDriver;
        this.properties = properties;
        this.codec = codec;
        this.queues = queues;
    }

    /**
     * 编码一条冻结回执的出站帧：WAL 帧 + 委托模块回执帧。
     *
     * <p>本方法只编码，不发送；调用方释放 accountLock 后通过 {@link #offerSeqFrame} /
     * {@link #offerAckFrame} 执行真正的 Aeron offer。
     *
     * @param opSeq          操作账户序列号
     * @param linkSeq        发送委托冻结序列号
     * @param kafkaTopicId   原始委托输入的 topic id
     * @param kafkaPartition 原始委托输入的分区
     * @param kafkaOffset    原始委托输入的 offset
     * @param symbol         冻结回执的 symbol
     * @param results        冻结回执事件
     */
    public PendingOffer preparePublish(long opSeq, long linkSeq, int kafkaTopicId,
                                       int kafkaPartition, long kafkaOffset, String symbol,
                                       List<OrderFreezeResultEvent> results) {
        if (!running) {
            throw new IllegalStateException("account freeze ack aeron publisher is not running");
        }
        byte[] ackPayload = codec.encodeFreezeResultBatch(new AeronFreezeResultBatch(
                linkSeq, symbol, kafkaTopicId, kafkaPartition, kafkaOffset, results));
        WalRecord record = new WalRecord(
                ModuleId.ACCOUNT.id(),
                RecordType.INPUT_APPLIED.id(),
                LinkType.FREEZE_ACK.id(),
                opSeq,
                linkSeq,
                0,
                new KafkaInputRef(kafkaTopicId, kafkaPartition, kafkaOffset),
                List.of(new AeronWalOutput(
                        properties.freezeAckStreamId(), linkSeq, 0, 1, ackPayload)));

        ExpandableArrayBuffer buffer = buffers.get();
        int walLength = codec.encodeWalRecord(record, buffer, 0);
        byte[] seqFrame = new byte[walLength];
        buffer.getBytes(0, seqFrame, 0, walLength);

        // 委托只收回执本身，不需要 WAL 头 / Kafka offset。
        byte[] ackFrame = new byte[Integer.BYTES + ackPayload.length];
        UnsafeBuffer ackBuffer = new UnsafeBuffer(ackFrame);
        ackBuffer.putInt(0, ackPayload.length, ByteOrder.BIG_ENDIAN);
        ackBuffer.putBytes(Integer.BYTES, ackPayload);
        return new PendingOffer(PendingOffer.Kind.FREEZE_ACK, opSeq, linkSeq, seqFrame, ackFrame);
    }

    /**
     * 发送一条账户「输入应用顺序」WAL 记录（{@link RecordType#APPLY_ORDER}）。
     *
     * <p>必须在 {@code accountLock} 内、apply 之前调用：记录
     * {@code (account opSeq, 输入模块, 输入链路, 输入 linkSeq)}。重放时按 account opSeq
     * 排序，才能恢复 FREEZE / SETTLE / DEPOSIT 跨链路的原始执行顺序（WAL 物理顺序由
     * 多个发送线程 / publication 决定，与账户实际执行顺序无关）。
     *
     * <p>记录没有 Aeron 输出；头里的 linkSeq 复用 account opSeq，作为
     * {@link LinkType#ACCOUNT_APPLIED} 链路的单调序号，同时用于 WAL 分段。
     */
    public void publishApplyOrder(long opSeq, ModuleId inputModule, int inputLinkType,
                                  long inputLinkSeq) {
        if (!running) {
            throw new IllegalStateException("account seq publisher is not running");
        }
        WalRecord record = new WalRecord(
                ModuleId.ACCOUNT.id(),
                RecordType.APPLY_ORDER.id(),
                LinkType.ACCOUNT_APPLIED.id(),
                opSeq,
                opSeq,
                0,
                new PeerInputRef(inputModule.id(), inputLinkType, inputLinkSeq, 0, 1),
                List.of());
        ExpandableArrayBuffer buffer = buffers.get();
        int walLength = codec.encodeWalRecord(record, buffer, 0);
        byte[] frame = new byte[walLength];
        buffer.getBytes(0, frame, 0, walLength);
        ConcurrentPublication publication = seqPublication;
        if (publication == null) {
            throw new IllegalStateException("account seq publication is not started");
        }
        long result = awaitOffer(publication, frame);
        if (result < 0) {
            throw new IllegalStateException("failed to send account apply-order WAL: opSeq="
                    + opSeq + ", linkType=" + inputLinkType + ", linkSeq=" + inputLinkSeq
                    + ", result=" + result);
        }
    }

    /** 发送冻结回执 WAL 帧到序列号模块；由业务 serviceImpl 在释放 accountLock 后调用。 */
    public void offerSeqFrame(byte[] frame, long opSeq) {
        ConcurrentPublication publication = seqPublication;
        if (publication == null) {
            throw new IllegalStateException("seq publication is not started");
        }
        long result = awaitOffer(publication, frame);
        if (result < 0) {
            throw new IllegalStateException("failed to send freeze ack WAL to seq module: "
                    + "opSeq=" + opSeq + ", result=" + result);
        }
    }

    /** 发送冻结回执帧到委托模块；由业务 serviceImpl 在释放 accountLock 后调用。 */
    public void offerAckFrame(byte[] frame, long opSeq) {
        ConcurrentPublication publication = ackPublication;
        if (publication == null) {
            throw new IllegalStateException("freeze ack publication is not started");
        }
        long result = awaitOffer(publication, frame);
        if (result < 0) {
            throw new IllegalStateException("failed to send freeze ack to order module: opSeq="
                    + opSeq + ", result=" + result);
        }
    }

    /** 未连接 / 背压 / admin 动作时一直重试，直到发送成功或运行状态中止。 */
    private long awaitOffer(ConcurrentPublication publication, byte[] frame) {
        UnsafeBuffer buffer = new UnsafeBuffer(frame);
        long result = publication.offer(buffer, 0, frame.length);
        while (result == Publication.BACK_PRESSURED
                || result == Publication.ADMIN_ACTION
                || result == Publication.NOT_CONNECTED) {
            if (!running || Thread.currentThread().isInterrupted()) {
                return Publication.CLOSED;
            }
            LockSupport.parkNanos(result == Publication.BACK_PRESSURED
                    ? BACK_PRESSURED_PARK_NANOS : RETRY_PARK_NANOS);
            result = publication.offer(buffer, 0, frame.length);
        }
        return result;
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        ConcurrentPublication seq = null;
        ConcurrentPublication ack = null;
        try {
            seq = mediaDriver.aeron().addPublication(
                    properties.seqAppendChannel(), properties.seqAccountStreamId());
            ack = mediaDriver.aeron().addPublication(
                    properties.channel(), properties.freezeAckStreamId());
        } catch (RuntimeException e) {
            if (seq != null) {
                seq.close();
            }
            if (ack != null) {
                ack.close();
            }
            throw new IllegalStateException("failed to create freeze ack publications", e);
        }
        seqPublication = seq;
        ackPublication = ack;
        queues.registerPublication(QueueBacklogStats.AERON_SEQ_ACK, seq);
        queues.registerPublication(QueueBacklogStats.AERON_FREEZE_ACK, ack);
        running = true;
        log.debug("account freeze ack aeron publisher started: channel={}, accountSeqStream={}, "
                        + "ackStream={}", properties.channel(),
                properties.seqAccountStreamId(), properties.freezeAckStreamId());
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        ConcurrentPublication seq = seqPublication;
        ConcurrentPublication ack = ackPublication;
        seqPublication = null;
        ackPublication = null;
        if (seq != null) {
            seq.close();
        }
        if (ack != null) {
            ack.close();
        }
        log.debug("account freeze ack aeron publisher stopped");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 56;
    }
}
