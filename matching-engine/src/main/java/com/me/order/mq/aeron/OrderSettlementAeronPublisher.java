package com.me.order.mq.aeron;

import com.me.account.dto.AeronSettlementBatch;
import com.me.account.dto.TradeSettlementCommand;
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
 * 委托 → 序列号模块 / 账户模块的清算账单 Aeron 发布器。
 *
 * <p>一条冻结回执批次产生的全部清算命令封装成一条 WAL 记录：
 * <ul>
 *   <li>头：module=ORDER、linkType=SETTLE、opSeq（主序列号）、linkSeq（发送账户结算
 *       序列号）、inputRef=Peer(ACCOUNT/FREEZE_ACK, ackLinkSeq)；</li>
 *   <li>body：有清算输出时是一个 Aeron 输出，payload 是 Fory 编码的
 *       {@link AeronSettlementBatch}；没有输出时为空，仍写一条 WAL 保留输入顺序。</li>
 * </ul>
 *
 * <p>先发序列号模块（只发送 WAL，不等待 force），再发账户模块（执行清算）。
 * 两条链路都是主流程必需：未连接 / 持续背压时在发送线程内阻塞重试，
 * 直到链路恢复或运行状态停止。
 * 发送顺序由业务 serviceImpl 在释放 {@code orderLock} 后执行，发布器只提供
 * {@link #offerSeqFrame} / {@link #offerSettleFrame} 两个传输方法。账户发送 Kafka 前会
 * 查询序列号模块，确认本条 WAL 已持久化。
 *
 * <p>线上格式都是 4 字节大端长度前缀 + 负载：
 * <ul>
 *   <li>seq stream（默认 2001）：{@code WalRecordCodec} 编码的 WAL 记录字节；</li>
 *   <li>settle stream（默认 2004）：Fory 编码的 {@link AeronSettlementBatch}。</li>
 * </ul>
 *
 * <p>phase=56：晚于 media driver（55），早于账户侧清算消费者与 Kafka 消费者。
 */
@Component
public final class OrderSettlementAeronPublisher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OrderSettlementAeronPublisher.class);

    private static final long RETRY_PARK_NANOS = 100_000L;
    /** 流控窗口已满（BACK_PRESSURED）时的重试间隔。 */
    private static final long BACK_PRESSURED_PARK_NANOS =
            TimeUnit.MILLISECONDS.toNanos(10);

    private final AeronMediaDriver mediaDriver;
    private final AeronProperties properties;
    private final AeronCodec codec;
    private final QueueBacklogStats queues;
    private final ThreadLocal<ExpandableArrayBuffer> buffers =
            ThreadLocal.withInitial(() -> new ExpandableArrayBuffer(8192));
    /** 单批编码的墙钟累计：Fory 账单 / WAL 帧 / 2004 帧。 */

    private volatile ConcurrentPublication seqPublication;
    private volatile ConcurrentPublication settlePublication;
    private volatile boolean running;

    public OrderSettlementAeronPublisher(AeronMediaDriver mediaDriver,
                                         AeronProperties properties,
                                         AeronCodec codec,
                                         QueueBacklogStats queues) {
        this.mediaDriver = mediaDriver;
        this.properties = properties;
        this.codec = codec;
        this.queues = queues;
    }

    /**
     * 编码一条冻结回执输入对应的出站帧，并在有清算输出时带上账户清算账单。
     *
     * <p>每条冻结回执输入都会写一条 WAL（即使没有清算命令）：有输出时
     * {@code linkType=SETTLE}、带 Aeron 输出；没有输出时 {@code linkType=0/linkSeq=0}、
     * 只有 inputRef。这样序列号模块里的委托 WAL 是完整的输入日志，可按 opSeq 回放。
     *
     * <p>本方法只编码，不发送；调用方释放 orderLock 后通过 {@link #offerSeqFrame} /
     * {@link #offerSettleFrame} 执行真正的 Aeron offer。
     *
     * @param opSeq          操作委托序列号（该冻结回执输入）
     * @param ackLinkSeq     冻结回执的对标序列号（ACCOUNT/FREEZE_ACK）
     * @param symbol         清算账单的 symbol
     * @param settleLinkSeq  发送账户结算序列号；没有清算输出时为 0
     * @param kafkaTopicId   原始委托输入的 topic id
     * @param kafkaPartition 原始委托输入的分区
     * @param kafkaOffset    原始委托输入的 offset
     * @param commands       清算命令
     */
    public PendingOffer prepareAckInput(long opSeq, long ackLinkSeq, String symbol,
                                        long settleLinkSeq, int kafkaTopicId, int kafkaPartition,
                                        long kafkaOffset, List<TradeSettlementCommand> commands) {
        if (!running) {
            throw new IllegalStateException("order settlement aeron publisher is not running");
        }
        boolean hasOutput = settleLinkSeq > 0 && commands != null && !commands.isEmpty();
        byte[] settlePayload = hasOutput
                ? codec.encodeSettlementBatch(new AeronSettlementBatch(
                        settleLinkSeq, symbol, kafkaTopicId, kafkaPartition, kafkaOffset, commands))
                : null;

        WalRecord record = new WalRecord(
                ModuleId.ORDER.id(),
                RecordType.INPUT_APPLIED.id(),
                hasOutput ? LinkType.SETTLE.id() : 0,
                opSeq,
                hasOutput ? settleLinkSeq : 0,
                0,
                new PeerInputRef(ModuleId.ACCOUNT.id(), LinkType.FREEZE_ACK.id(),
                        ackLinkSeq, 0, 1),
                hasOutput
                        ? List.of(new AeronWalOutput(
                                properties.settleStreamId(), settleLinkSeq, 0, 1, settlePayload))
                        : List.of());

        ExpandableArrayBuffer buffer = buffers.get();
        int walLength = codec.encodeWalRecord(record, buffer, 0);
        byte[] seqFrame = new byte[walLength];
        buffer.getBytes(0, seqFrame, 0, walLength);
        if (!hasOutput) {
            return new PendingOffer(PendingOffer.Kind.SETTLE, opSeq, 0, seqFrame, null);
        }

        // 账户只收清算账单本身，不需要 WAL 头 / Kafka offset。
        byte[] settleFrame = new byte[Integer.BYTES + settlePayload.length];
        UnsafeBuffer settleBuffer = new UnsafeBuffer(settleFrame);
        settleBuffer.putInt(0, settlePayload.length, ByteOrder.BIG_ENDIAN);
        settleBuffer.putBytes(Integer.BYTES, settlePayload);
        return new PendingOffer(PendingOffer.Kind.SETTLE, opSeq, settleLinkSeq, seqFrame,
                settleFrame);
    }

    /**
     * 冻结回执输入的 opSeq journal：加锁并分配 opSeq 后、修改委托内存状态之前同步写入。
     *
     * <p>只记录 {@code (opSeq, 输入 PeerRef)}，不携带撮合 / 清算参数与 Aeron 输出；
     * 与批次末尾 {@link #prepareAckInput} 写的完成记录（同 opSeq，带 2004 payload）
     * 共同构成一次完整输入：journal + 完成记录。只有 journal 没有完成记录，说明原始
     * 执行在写完成记录前中断，回放侧不得把它当作已应用，应留给队列缺口回补走 live
     * 路径完整重做（含清算输出）。
     *
     * <p>调用方必须在持有 symbol update 锁、分配 opSeq 之后立即调用，保证
     * 「加锁 → next opSeq → opSeq WAL → 操作委托」的顺序；回放路径不得调用。
     */
    public void offerAckInputJournal(long opSeq, long ackLinkSeq) {
        if (!running) {
            throw new IllegalStateException("order settlement aeron publisher is not running");
        }
        WalRecord record = new WalRecord(
                ModuleId.ORDER.id(),
                RecordType.INPUT_APPLIED.id(),
                0,
                opSeq,
                0,
                0,
                new PeerInputRef(ModuleId.ACCOUNT.id(), LinkType.FREEZE_ACK.id(),
                        ackLinkSeq, 0, 1),
                List.of());
        ExpandableArrayBuffer buffer = buffers.get();
        int walLength = codec.encodeWalRecord(record, buffer, 0);
        byte[] seqFrame = new byte[walLength];
        buffer.getBytes(0, seqFrame, 0, walLength);
        offerSeqFrame(seqFrame, opSeq);
    }

    /**
     * 撤单输入对应的出站帧：仅有一条输入 record，可有清算输出，也可以没有。
     *
     * <p>有清算命令时写 SETTLE WAL + 账户账单；全部命令不可撤时也写一条只有
     * {@code KafkaInputRef}、无输出的 INPUT_APPLIED WAL，保证委托 orderSeq 在 WAL 中
     * 连续。撤单没有对端输入 ack，inputRef 用原始撤单 Kafka 位置。
     */
    public PendingOffer prepareCancel(long opSeq, long settleLinkSeq, String symbol,
                                      int kafkaTopicId, int kafkaPartition, long kafkaOffset,
                                      List<TradeSettlementCommand> commands) {
        if (!running) {
            throw new IllegalStateException("order settlement aeron publisher is not running");
        }
        boolean hasOutput = settleLinkSeq > 0 && commands != null && !commands.isEmpty();
        byte[] settlePayload = hasOutput
                ? codec.encodeSettlementBatch(new AeronSettlementBatch(
                        settleLinkSeq, symbol, kafkaTopicId, kafkaPartition, kafkaOffset,
                        commands))
                : null;
        WalRecord record = new WalRecord(
                ModuleId.ORDER.id(),
                RecordType.INPUT_APPLIED.id(),
                hasOutput ? LinkType.SETTLE.id() : 0,
                opSeq,
                hasOutput ? settleLinkSeq : 0,
                0,
                new KafkaInputRef(kafkaTopicId, kafkaPartition, kafkaOffset),
                hasOutput
                        ? List.of(new AeronWalOutput(properties.settleStreamId(),
                                settleLinkSeq, 0, 1, settlePayload))
                        : List.of());

        ExpandableArrayBuffer buffer = buffers.get();
        int walLength = codec.encodeWalRecord(record, buffer, 0);
        byte[] seqFrame = new byte[walLength];
        buffer.getBytes(0, seqFrame, 0, walLength);
        if (!hasOutput) {
            return new PendingOffer(PendingOffer.Kind.INPUT_ONLY, opSeq, 0, seqFrame, null);
        }

        byte[] settleFrame = new byte[Integer.BYTES + settlePayload.length];
        UnsafeBuffer settleBuffer = new UnsafeBuffer(settleFrame);
        settleBuffer.putInt(0, settlePayload.length, ByteOrder.BIG_ENDIAN);
        settleBuffer.putBytes(Integer.BYTES, settlePayload);
        return new PendingOffer(PendingOffer.Kind.SETTLE, opSeq, settleLinkSeq, seqFrame,
                settleFrame);
    }

    /** 发送清算 WAL 帧到序列号模块；由业务 serviceImpl 在释放 orderLock 后调用。 */
    public void offerSeqFrame(byte[] frame, long opSeq) {
        ConcurrentPublication publication = seqPublication;
        if (publication == null) {
            throw new IllegalStateException("seq publication is not started");
        }
        long result = awaitOffer(publication, frame);
        if (result < 0) {
            throw new IllegalStateException("failed to send settlement WAL to seq module: "
                    + "opSeq=" + opSeq + ", result=" + result);
        }
    }

    /** 发送清算账单帧到账户模块；没有清算输出时不调用。 */
    public void offerSettleFrame(byte[] frame, long opSeq) {
        ConcurrentPublication publication = settlePublication;
        if (publication == null) {
            throw new IllegalStateException("settle publication is not started");
        }
        long result = awaitOffer(publication, frame);
        if (result < 0) {
            throw new IllegalStateException("failed to send settlement bill to account module: "
                    + "opSeq=" + opSeq + ", result=" + result);
        }
    }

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
        ConcurrentPublication settle = null;
        try {
            seq = mediaDriver.aeron().addPublication(
                    properties.seqAppendChannel(), properties.seqStreamId());
            settle = mediaDriver.aeron().addPublication(
                    properties.channel(), properties.settleStreamId());
        } catch (RuntimeException e) {
            if (seq != null) {
                seq.close();
            }
            if (settle != null) {
                settle.close();
            }
            throw new IllegalStateException("failed to create settlement publications", e);
        }
        seqPublication = seq;
        settlePublication = settle;
        queues.registerPublication(QueueBacklogStats.AERON_SEQ_SETTLE, seq);
        queues.registerPublication(QueueBacklogStats.AERON_SETTLE, settle);
        running = true;
        log.debug("order settlement aeron publisher started: channel={}, seqStream={}, "
                        + "settleStream={}", properties.channel(), properties.seqStreamId(),
                properties.settleStreamId());
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        ConcurrentPublication seq = seqPublication;
        ConcurrentPublication settle = settlePublication;
        seqPublication = null;
        settlePublication = null;
        if (seq != null) {
            seq.close();
        }
        if (settle != null) {
            settle.close();
        }
        log.debug("order settlement aeron publisher stopped");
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
