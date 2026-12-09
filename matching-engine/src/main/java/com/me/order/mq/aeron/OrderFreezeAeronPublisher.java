package com.me.order.mq.aeron;

import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.FundsCommand;
import com.me.aeron.AeronCodec;
import com.me.aeron.AeronMediaDriver;
import com.me.aeron.AeronProperties;
import com.me.aeron.PendingOffer;
import com.me.kafka.TopicIds;
import com.me.metrics.QueueBacklogStats;
import com.me.order.dto.OrderOffsetSeq;
import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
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
 * 委托 → 序列号模块 / 账户模块的冻结账单 Aeron 发布器。
 *
 * <p>一个 Kafka 输入 record 产生的全部冻结命令封装成一条 {@link WalRecord}：
 * <ul>
 *   <li>头：module=ORDER、linkType=FREEZE、opSeq（主序列号）、linkSeq（发送账户冻结
 *       序列号）、inputRef=Kafka(topic/partition/offset)；</li>
 *   <li>body：一个 Aeron 输出，payload 是 Fory 编码的 {@link AeronFreezeCommandsBatch}。</li>
 * </ul>
 *
 * <p>发两条消息：先发序列号模块的完整 WAL 记录（只发送，不等待 force 持久化），
 * 再发账户模块的冻结账单
 * （执行冻结；不含 WAL 头 / Kafka offset）。两条消息携带同一个 {@code linkSeq}。
 *
 * <p>线上格式都是 4 字节大端长度前缀 + 负载：
 * <ul>
 *   <li>seq stream（默认 2001）：{@code WalRecordCodec} 编码的 WAL 记录字节；</li>
 *   <li>freeze stream（默认 2002）：Fory 编码的 {@link AeronFreezeCommandsBatch}。</li>
 * </ul>
 * 序列号模块与账户模块都是主流程必需：未连接 / 持续背压时在发送线程内阻塞重试，
 * 直到链路恢复或运行状态停止。账户发送 Kafka 前会查询序列号模块，确认本条 WAL 已持久化。
 *
 * <p>phase=56：晚于 media driver（55），早于 Kafka 消费者（100）。
 * {@link #prepareFreeze} 在 {@code orderLock} 内只编码并返回纯数据 {@link PendingOffer}；
 * {@code OrderFreezeOfferSender} 按入队顺序把记录交给
 * {@code OrderOperationServiceImpl.offerFreeze} 发送，避免订阅方背压时持锁等待。
 * 命令入口锁 + 单线程 sender 保证链路序号顺序与 WAL 写入顺序一致。
 */
@Component
public final class OrderFreezeAeronPublisher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OrderFreezeAeronPublisher.class);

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
    private volatile ConcurrentPublication freezePublication;
    private volatile boolean running;

    public OrderFreezeAeronPublisher(AeronMediaDriver mediaDriver,
                                     AeronProperties properties,
                                     AeronCodec codec,
                                     QueueBacklogStats queues) {
        this.mediaDriver = mediaDriver;
        this.properties = properties;
        this.codec = codec;
        this.queues = queues;
    }

    /**
     * 编码一条冻结账单的出站帧（WAL + 冻结账单），返回纯数据 {@link PendingOffer}。
     *
     * <p>必须在 {@code orderLock} 内调用，保证 linkSeq 顺序与 WAL 写入顺序一致；
     * 真正的 Aeron offer 由 {@code OrderOperationServiceImpl.offerFreeze} 在释放锁后执行。
     *
     * @param input    输入 Kafka record 与主序列号
     * @param linkSeq  发送账户冻结序列号
     * @param symbol   冻结账单的 symbol
     * @param commands 本 record 产生的冻结命令
     */
    public PendingOffer prepareFreeze(OrderOffsetSeq input, long linkSeq, String symbol,
                                      List<FundsCommand> commands) {
        if (!running) {
            throw new IllegalStateException("order freeze aeron publisher is not running");
        }
        int kafkaTopicId = TopicIds.topicId(input.topic());
        byte[] freezePayload = codec.encodeFreezeBatch(new AeronFreezeCommandsBatch(
                linkSeq, symbol, kafkaTopicId, input.partition(), input.offset(), commands));
        WalRecord record = new WalRecord(
                ModuleId.ORDER.id(),
                RecordType.INPUT_APPLIED.id(),
                LinkType.FREEZE.id(),
                input.orderSeq(),
                linkSeq,
                0,
                new KafkaInputRef(kafkaTopicId, input.partition(), input.offset()),
                List.of(new AeronWalOutput(
                        properties.freezeStreamId(), linkSeq, 0, 1, freezePayload)));

        ExpandableArrayBuffer buffer = buffers.get();
        int walLength = codec.encodeWalRecord(record, buffer, 0);
        byte[] seqFrame = new byte[walLength];
        buffer.getBytes(0, seqFrame, 0, walLength);

        // 账户只收冻结账单本身，不需要 WAL 头 / Kafka offset。
        byte[] accountFrame = new byte[Integer.BYTES + freezePayload.length];
        UnsafeBuffer accountBuffer = new UnsafeBuffer(accountFrame);
        accountBuffer.putInt(0, freezePayload.length, ByteOrder.BIG_ENDIAN);
        accountBuffer.putBytes(Integer.BYTES, freezePayload);

        return new PendingOffer(PendingOffer.Kind.FREEZE, input.orderSeq(), linkSeq,
                seqFrame, accountFrame);
    }

    /**
     * 编码一条“只有输入、没有出站账单”的委托 WAL 记录。
     *
     * <p>每个 Kafka 输入 record 都分配了 orderSeq；即使全部命令被拒绝、没有冻结账单，
     * 也写一条无输出的 INPUT_APPLIED 记录，保证委托 orderSeq 在 WAL 中连续。记录带
     * {@code KafkaInputRef}，回放时按原记录重执行。
     */
    public PendingOffer prepareInputOnly(OrderOffsetSeq input) {
        if (!running) {
            throw new IllegalStateException("order freeze aeron publisher is not running");
        }
        WalRecord record = new WalRecord(
                ModuleId.ORDER.id(),
                RecordType.INPUT_APPLIED.id(),
                0,
                input.orderSeq(),
                0,
                0,
                new KafkaInputRef(TopicIds.topicId(input.topic()),
                        input.partition(), input.offset()),
                List.of());

        ExpandableArrayBuffer buffer = buffers.get();
        int walLength = codec.encodeWalRecord(record, buffer, 0);
        byte[] seqFrame = new byte[walLength];
        buffer.getBytes(0, seqFrame, 0, walLength);
        return new PendingOffer(PendingOffer.Kind.INPUT_ONLY, input.orderSeq(), 0,
                seqFrame, null);
    }

    /** 发送冻结 WAL 帧到序列号模块；由业务 serviceImpl 在释放 orderLock 后调用。 */
    public void offerSeqFrame(byte[] frame, long opSeq) {
        ConcurrentPublication publication = seqPublication;
        if (publication == null) {
            throw new IllegalStateException("seq publication is not started");
        }
        long result = awaitOffer(publication, frame);
        if (result < 0) {
            throw new IllegalStateException("failed to send WAL append to seq module: opSeq="
                    + opSeq + ", result=" + result);
        }
    }

    /** 发送冻结账单帧到账户模块；由业务 serviceImpl 在释放 orderLock 后调用。 */
    public void offerFreezeFrame(byte[] frame, long opSeq) {
        ConcurrentPublication publication = freezePublication;
        if (publication == null) {
            throw new IllegalStateException("freeze publication is not started");
        }
        long result = awaitOffer(publication, frame);
        if (result < 0) {
            throw new IllegalStateException("failed to send freeze batch to account module: "
                    + "opSeq=" + opSeq + ", result=" + result);
        }
    }

    /**
     * 向 publication 发送一条消息，返回最后一次 {@code offer} 结果。
     *
     * <p>{@link ConcurrentPublication#offer} 是异步（非阻塞）发送：只把字节写入本地
     * term buffer 就立即返回，不做网络往返，也不等待订阅方消费。返回成功只表示消息
     * 已进入本地发送缓冲，不代表序列号 / 账户模块已收到或处理（持久化确认由账户模块
     * 发送前查询序列号模块完成）。
     *
     * <p>{@code offer} 返回值含义：
     * <ul>
     *   <li>{@code >= 0}：成功，返回消息写入后的新 stream position（不是字节数）；</li>
     *   <li>{@link Publication#NOT_CONNECTED} (-1)：通道上没有订阅者；</li>
     *   <li>{@link Publication#BACK_PRESSURED} (-2)：订阅方流控窗口已满，本地发送缓冲无空间；</li>
     *   <li>{@link Publication#ADMIN_ACTION} (-3)：通道正在执行管理动作（如 term / cursor drain），应重试；</li>
     *   <li>{@link Publication#CLOSED} (-4)：publication 已关闭；</li>
     *   <li>{@link Publication#MAX_POSITION_EXCEEDED} (-5)：超过 term 旋转位置上限（发送端严重落后）。</li>
     * </ul>
     *
     * <p>NOT_CONNECTED / BACK_PRESSURED / ADMIN_ACTION 时一直重试，直到发送成功或
     * 运行状态中止（返回 CLOSED）；BACK_PRESSURED（窗口满）等 10ms，其余等 100µs。
     * 本方法会阻塞发送线程，但只在业务侧释放模块锁之后执行，不会放大为持锁等待。
     */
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
        ConcurrentPublication freeze = null;
        try {
            seq = mediaDriver.aeron().addPublication(
                    properties.seqAppendChannel(), properties.seqStreamId());
            freeze = mediaDriver.aeron().addPublication(
                    properties.channel(), properties.freezeStreamId());
        } catch (RuntimeException e) {
            if (seq != null) {
                seq.close();
            }
            if (freeze != null) {
                freeze.close();
            }
            throw new IllegalStateException("failed to create order freeze publications", e);
        }
        seqPublication = seq;
        freezePublication = freeze;
        queues.registerPublication(QueueBacklogStats.AERON_SEQ_FREEZE, seq);
        queues.registerPublication(QueueBacklogStats.AERON_FREEZE, freeze);
        running = true;
        log.debug("order freeze aeron publisher started: channel={}, seqStream={}, freezeStream={}",
                properties.channel(), properties.seqStreamId(), properties.freezeStreamId());
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        ConcurrentPublication seq = seqPublication;
        ConcurrentPublication freeze = freezePublication;
        seqPublication = null;
        freezePublication = null;
        if (seq != null) {
            seq.close();
        }
        if (freeze != null) {
            freeze.close();
        }
        log.debug("order freeze aeron publisher stopped");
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
