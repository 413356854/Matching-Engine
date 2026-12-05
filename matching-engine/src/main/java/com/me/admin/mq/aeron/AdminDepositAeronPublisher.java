package com.me.admin.mq.aeron;

import com.me.account.dto.AeronDepositCommandsBatch;
import com.me.account.dto.FundsCommand;
import com.me.aeron.AeronCodec;
import com.me.aeron.AeronMediaDriver;
import com.me.aeron.AeronProperties;
import com.me.aeron.SeqWatermarkClient;
import com.me.metrics.QueueBacklogStats;
import com.me.seq.protocol.AdminInputRef;
import com.me.seq.protocol.AeronWalOutput;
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
 * admin → 序列号模块 / 账户模块的充值、提现发布器。
 *
 * <p>与冻结 / 清算链路一致：先写 WAL，再发账户：
 * <ul>
 *   <li>WAL 记录头：module=ADMIN、linkType=DEPOSIT、opSeq/linkSeq（admin 充提序号）、
 *       inputRef={@link AdminInputRef}；</li>
 *   <li>body：一个 Aeron 输出，payload 是 Fory 编码的 {@link AeronDepositCommandsBatch}；</li>
 *   <li>随后把同一份 payload 发到 account 的 deposit stream（默认 2009）。</li>
 * </ul>
 *
 * <p>账户按 linkSeq 去重并推进「接收系统充提序列号」；WAL 记录供快照恢复后重放。
 * 序号在每次发布前向序列号模块查询当前 ADMIN/DEPOSIT 最大 linkSeq，取
 * {@code max(本地, 水位) + 1}，重启后不会复用已经写入 WAL 的序号。
 *
 * <p>phase=57：晚于 media driver / 序列号模块 / 水位客户端（55、56），早于账户 poller（60）。
 */
@Component
public final class AdminDepositAeronPublisher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(AdminDepositAeronPublisher.class);

    private static final long RETRY_PARK_NANOS = 100_000L;
    private static final long BACK_PRESSURED_PARK_NANOS =
            TimeUnit.MILLISECONDS.toNanos(10);

    private final AeronMediaDriver mediaDriver;
    private final AeronProperties properties;
    private final AeronCodec codec;
    private final SeqWatermarkClient seqClient;
    private final QueueBacklogStats queues;
    private final ThreadLocal<ExpandableArrayBuffer> buffers =
            ThreadLocal.withInitial(() -> new ExpandableArrayBuffer(4096));

    private volatile ConcurrentPublication seqPublication;
    private volatile ConcurrentPublication depositPublication;
    private volatile boolean running;
    /** 串行化序号分配与 WAL 写入，保证 linkSeq 与写入顺序一致。 */
    private long lastDepositSeq;

    public AdminDepositAeronPublisher(AeronMediaDriver mediaDriver,
                                      AeronProperties properties,
                                      AeronCodec codec,
                                      SeqWatermarkClient seqClient,
                                      QueueBacklogStats queues) {
        this.mediaDriver = mediaDriver;
        this.properties = properties;
        this.codec = codec;
        this.seqClient = seqClient;
        this.queues = queues;
    }

    /**
     * 写入一条充值 / 提现 WAL，并发送给账户模块。
     *
     * @return 本次分配到的 deposit linkSeq
     */
    public synchronized long publish(FundsCommand command) {
        if (!running) {
            throw new IllegalStateException("admin deposit aeron publisher is not running");
        }
        long linkSeq = nextDepositSeq();
        AeronDepositCommandsBatch batch =
                new AeronDepositCommandsBatch(linkSeq, List.of(command));
        byte[] payload = codec.encodeDepositBatch(batch);

        WalRecord record = new WalRecord(
                ModuleId.ADMIN.id(),
                RecordType.INPUT_APPLIED.id(),
                LinkType.DEPOSIT.id(),
                linkSeq,
                linkSeq,
                0,
                new AdminInputRef(linkSeq, linkSeq),
                List.of(new AeronWalOutput(
                        properties.depositStreamId(), linkSeq, 0, 1, payload)));

        ExpandableArrayBuffer buffer = buffers.get();
        int walLength = codec.encodeWalRecord(record, buffer, 0);
        byte[] seqFrame = new byte[walLength];
        buffer.getBytes(0, seqFrame, 0, walLength);

        byte[] depositFrame = new byte[Integer.BYTES + payload.length];
        UnsafeBuffer depositBuffer = new UnsafeBuffer(depositFrame);
        depositBuffer.putInt(0, payload.length, ByteOrder.BIG_ENDIAN);
        depositBuffer.putBytes(Integer.BYTES, payload);

        ConcurrentPublication seq = seqPublication;
        ConcurrentPublication deposit = depositPublication;
        if (seq == null || deposit == null) {
            throw new IllegalStateException("admin deposit publications are not started");
        }
        // 先 WAL 后账单：账户可能已应用但 WAL 丢失的窗口由“WAL 先写”尽量缩小。
        offer(seq, seqFrame, "WAL", linkSeq);
        offer(deposit, depositFrame, "deposit", linkSeq);
        return linkSeq;
    }

    /** 取 max(本地, 序列号模块水位) + 1；水位查询失败直接抛错，绝不复用序号。 */
    private long nextDepositSeq() {
        long durable = seqClient.durableLinkSeqStrict(
                ModuleId.ADMIN, LinkType.DEPOSIT.id());
        long next = Math.max(lastDepositSeq, durable) + 1;
        lastDepositSeq = next;
        return next;
    }

    private void offer(ConcurrentPublication publication, byte[] frame, String what,
                       long linkSeq) {
        UnsafeBuffer buffer = new UnsafeBuffer(frame);
        long result = publication.offer(buffer, 0, frame.length);
        while (result == Publication.BACK_PRESSURED
                || result == Publication.ADMIN_ACTION
                || result == Publication.NOT_CONNECTED) {
            if (!running || Thread.currentThread().isInterrupted()) {
                result = Publication.CLOSED;
                break;
            }
            LockSupport.parkNanos(result == Publication.BACK_PRESSURED
                    ? BACK_PRESSURED_PARK_NANOS : RETRY_PARK_NANOS);
            result = publication.offer(buffer, 0, frame.length);
        }
        if (result < 0) {
            throw new IllegalStateException("failed to send admin deposit " + what
                    + ": linkSeq=" + linkSeq + ", result=" + result);
        }
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        ConcurrentPublication seq = null;
        ConcurrentPublication deposit = null;
        try {
            seq = mediaDriver.aeron().addPublication(
                    properties.seqAppendChannel(), properties.seqAdminStreamId());
            deposit = mediaDriver.aeron().addPublication(
                    properties.channel(), properties.depositStreamId());
        } catch (RuntimeException e) {
            if (seq != null) {
                seq.close();
            }
            if (deposit != null) {
                deposit.close();
            }
            throw new IllegalStateException("failed to create admin deposit publications", e);
        }
        seqPublication = seq;
        depositPublication = deposit;
        queues.registerPublication(QueueBacklogStats.AERON_SEQ_ADMIN, seq);
        queues.registerPublication(QueueBacklogStats.AERON_DEPOSIT, deposit);
        running = true;
        log.debug("admin deposit aeron publisher started: channel={}, seqStream={}, "
                        + "depositStream={}", properties.channel(),
                properties.seqAdminStreamId(), properties.depositStreamId());
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        ConcurrentPublication seq = seqPublication;
        ConcurrentPublication deposit = depositPublication;
        seqPublication = null;
        depositPublication = null;
        if (seq != null) {
            seq.close();
        }
        if (deposit != null) {
            deposit.close();
        }
        log.debug("admin deposit aeron publisher stopped");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 57;
    }
}
