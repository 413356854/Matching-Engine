package com.me.seq.receiver;

import com.me.seq.protocol.ControlMessage;
import com.me.seq.protocol.ControlMessageCodec;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.MsgType;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import com.me.seq.server.ServerMessages;
import io.aeron.FragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.Header;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.SleepingIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 序列号模块：从 Aeron 接收带序列号的记录并持久化，同时回答水位查询。
 *
 * <p>四条订阅：
 * <ul>
 *   <li>order append stream：委托模块的 WAL（ORDER/FREEZE、ORDER/SETTLE），4 字节大端
 *       长度前缀 + {@link WalRecordCodec} 字节；</li>
 *   <li>account append stream：账户模块的 WAL（ACCOUNT/FREEZE_ACK），格式相同；</li>
 *   <li>admin append stream：admin 模块的 WAL（ADMIN/DEPOSIT），格式相同；</li>
 *   <li>query stream：控制消息 `WATERMARK_REQ`（module + linkType），回复
 *       `WATERMARK_RESP`（durableLinkSeq）。</li>
 * </ul>
 *
 * <p>append 记录先写入页缓存，写完后立即推进 (module, linkType) 水位；刷盘由独立的
 * {@code seq-wal-flusher} 线程每 500ms 做一次，只决定读取可见性与重启恢复窗口，
 * 既不再阻塞水位查询，也不再阻塞 append 与查询应答。
 *
 * <p>落盘按接收方目录组织：deposit / freeze / settle 归 account，
 * freeze-ack / settle-ack 归 order；每个目录按到达顺序分配 accountLogSeq /
 * orderLogSeq 并写入 WAL 头。
 *
 * <p>append 没有 ack：发送方通过 query 确认持久化，符合第 9 条的「查询水位确认后才发 Kafka」。
 *
 * <p>本类不拥有 {@link io.aeron.Aeron}，关闭时只关闭自己的 subscription / publication。
 */
public final class SeqReceiver implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(SeqReceiver.class);

    private static final int APPEND_FRAGMENT_LIMIT = 64;
    private static final int QUERY_FRAGMENT_LIMIT = 8;
    /** 两次刷盘之间的最小间隔；只影响读取可见性，用于减少刷盘次数。 */
    private static final long FORCE_INTERVAL_MILLIS = 500;
    private static final int MAX_READ_RESPONSE_BYTES = 2 * 1024 * 1024;
    private static final int DEFAULT_READ_RECORDS = 1_000;
    private static final long QUERY_OFFER_TIMEOUT_NANOS = TimeUnit.MILLISECONDS.toNanos(500);
    private static final long QUERY_RETRY_NANOS = TimeUnit.MICROSECONDS.toNanos(50);

    private final SeqRecordStore store;
    private final Subscription orderAppendSubscription;
    private final Subscription accountAppendSubscription;
    private final Subscription adminAppendSubscription;
    private final Subscription querySubscription;
    private final Publication responsePublication;
    private final AtomicBoolean running = new AtomicBoolean();
    private final Thread pollThread;
    private final Thread flushThread;
    private final List<WalRecord> pendingAppends = new ArrayList<>(APPEND_FRAGMENT_LIMIT);
    /** 无法零拷贝时的复用缓冲；只在 seq-receiver-poll 线程使用。 */
    private byte[] appendBuffer = new byte[0];

    public SeqReceiver(io.aeron.Aeron aeron,
                       Path walDir,
                       String channel,
                       int orderAppendStreamId,
                       int accountAppendStreamId,
                       int adminAppendStreamId,
                       int queryStreamId,
                       int responseStreamId) throws IOException {
        this.store = new SeqRecordStore(walDir);
        this.orderAppendSubscription = aeron.addSubscription(channel, orderAppendStreamId);
        this.accountAppendSubscription = aeron.addSubscription(channel, accountAppendStreamId);
        this.adminAppendSubscription = aeron.addSubscription(channel, adminAppendStreamId);
        this.querySubscription = aeron.addSubscription(channel, queryStreamId);
        this.responsePublication = aeron.addPublication(channel, responseStreamId);
        this.pollThread = new Thread(this::pollLoop, "seq-receiver-poll");
        this.pollThread.setDaemon(true);
        this.flushThread = new Thread(this::flushLoop, "seq-wal-flusher");
        this.flushThread.setDaemon(true);
    }

    public void start() {
        if (running.compareAndSet(false, true)) {
            pollThread.start();
            flushThread.start();
        }
    }

    /** 委托 WAL append 订阅（2001）；用于主链队列堆积采样。 */
    public Subscription orderAppendSubscription() {
        return orderAppendSubscription;
    }

    /** 账户 WAL append 订阅（2007）；用于主链队列堆积采样。 */
    public Subscription accountAppendSubscription() {
        return accountAppendSubscription;
    }

    /** admin WAL append 订阅（2008）；用于主链队列堆积采样。 */
    public Subscription adminAppendSubscription() {
        return adminAppendSubscription;
    }

    /** 水位查询订阅（2005）；用于主链队列堆积采样。 */
    public Subscription querySubscription() {
        return querySubscription;
    }

    /** 水位查询响应发布（2006）；用于主链队列堆积采样。 */
    public Publication responsePublication() {
        return responsePublication;
    }

    private void pollLoop() {
        FragmentAssembler appendAssembler = new FragmentAssembler(this::onAppend);
        FragmentAssembler queryAssembler = new FragmentAssembler(this::onQuery);
        IdleStrategy idle = new SleepingIdleStrategy(TimeUnit.MICROSECONDS.toNanos(50));
        while (running.get()) {
            int work = 0;
            try {
                pendingAppends.clear();
                work += orderAppendSubscription.poll(appendAssembler, APPEND_FRAGMENT_LIMIT);
                work += accountAppendSubscription.poll(appendAssembler, APPEND_FRAGMENT_LIMIT);
                work += adminAppendSubscription.poll(appendAssembler, APPEND_FRAGMENT_LIMIT);
                if (!pendingAppends.isEmpty()) {
                    work += store.appendBatch(pendingAppends);
                    pendingAppends.clear();
                }
                // 刷盘已移到 seq-wal-flusher 线程：poll 线程只写页缓存，force 不再
                // 阻塞 ingest 与 2005 查询应答。
                work += querySubscription.poll(queryAssembler, QUERY_FRAGMENT_LIMIT);
            } catch (Throwable t) {
                log.error("seq-receiver poll failed", t);
            }
            idle.idle(work);
        }
    }

    /**
     * 周期刷盘线程：只调用 {@link SeqRecordStore#forcePending()}，不改写任何其他状态。
     *
     * <p>失败只记日志：pending 会留在原地，下个周期重试（与改造前在 poll 线程里的
     * 行为一致）。关闭时先停 poll 线程再停本线程，最后由 {@code store.close()} 做
     * 最后一次 force。
     */
    private void flushLoop() {
        while (running.get()) {
            try {
                Thread.sleep(FORCE_INTERVAL_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            if (!running.get()) {
                break;
            }
            try {
                store.forcePending();
            } catch (Throwable t) {
                log.error("seq-receiver WAL flush failed", t);
            }
        }
    }

    private void onAppend(DirectBuffer buffer, int offset, int length, Header header) {
        try {
            if (length < Integer.BYTES) {
                log.error("seq-receiver append frame too short: length={}", length);
                return;
            }
            int payloadLength = buffer.getInt(offset, ByteOrder.BIG_ENDIAN);
            if (payloadLength <= 0 || payloadLength != length - Integer.BYTES) {
                log.error("seq-receiver append length mismatch: prefix={}, fragment={}",
                        payloadLength, length);
                return;
            }
            ByteBuffer view = directView(buffer, offset + Integer.BYTES, payloadLength);
            if (view != null) {
                // 零拷贝：直接在 Aeron term buffer 上解码；decode 不保留该 buffer。
                pendingAppends.add(WalRecordCodec.decode(view));
            } else {
                pendingAppends.add(WalRecordCodec.decode(copyPayload(buffer,
                        offset + Integer.BYTES, payloadLength), payloadLength));
            }
        } catch (RuntimeException e) {
            log.error("failed to decode seq-receiver append frame: length={}", length, e);
        }
    }

    /**
     * 把 Aeron {@link DirectBuffer} 的 [offset, offset+length) 映射成只读 ByteBuffer 视图，
     * 不复制。buffer 实现不支持 byteBuffer() 时返回 null，由调用方走复用缓冲。
     */
    static ByteBuffer directView(DirectBuffer buffer, int offset, int length) {
        try {
            ByteBuffer byteBuffer = buffer.byteBuffer();
            if (byteBuffer == null) {
                return null;
            }
            ByteBuffer duplicate = byteBuffer.duplicate();
            int base = buffer.wrapAdjustment() + offset;
            if (base < 0 || base + length > duplicate.capacity()) {
                return null;
            }
            duplicate.position(base).limit(base + length);
            return duplicate.slice().order(ByteOrder.LITTLE_ENDIAN);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private byte[] copyPayload(DirectBuffer buffer, int offset, int length) {
        if (appendBuffer.length < length) {
            int capacity = Math.max(length, appendBuffer.length * 2 + 16);
            appendBuffer = new byte[capacity];
        }
        buffer.getBytes(offset, appendBuffer, 0, length);
        return appendBuffer;
    }

    private void onQuery(DirectBuffer buffer, int offset, int length, Header header) {
        try {
            byte[] data = new byte[length];
            buffer.getBytes(offset, data);
            ControlMessage message = ControlMessageCodec.decode(data);
            switch (MsgType.fromId(message.msgType())) {
                case WATERMARK_REQ -> handleWatermark(message);
                case READ_REQ -> handleRead(message);
                case READ_LOG_REQ -> handleReadByLogSeq(message);
                case READ_LINK_REQ -> handleReadByLinkSeq(message);
                case LOOKUP_REQ -> handleLookup(message);
                case HEALTH_REQ -> handleHealth(message);
                default -> log.error("unexpected seq-receiver query type: {}",
                        message.msgType());
            }
        } catch (RuntimeException e) {
            log.error("failed to handle seq-receiver query: length={}", length, e);
        }
    }

    private void handleWatermark(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        int linkType = body.get() & 0xFF;
        LinkType.fromId(linkType);
        long durableLinkSeq = store.maxLinkSeq(module, linkType);
        byte[] responseBody = ServerMessages.watermarkResp(durableLinkSeq, 0, 0, 3);
        offerResponse(ControlMessageCodec.encode(ServerMessages.control(
                MsgType.WATERMARK_RESP, 0, message.correlationId(), responseBody)));
    }

    private void handleRead(ControlMessage message) {
        SeqRecordStore.ReadResult read = readResult(message, false);
        respondRead(message.correlationId(), read);
    }

    /** 与 {@link #handleRead} 相同，但用 logSeq 作翻页游标（允许同一 opSeq 多条记录）。 */
    private void handleReadByLogSeq(ControlMessage message) {
        SeqRecordStore.ReadResult read = readResult(message, true);
        respondRead(message.correlationId(), read);
    }

    /**
     * 按链路参数块读取：根据 (linkType, fromLinkSeq..toLinkSeq) 定位发送方链路文件，
     * 只读取覆盖该区间的文件，不扫描模块全部 WAL。
     */
    private void handleReadByLinkSeq(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        int linkType = body.get() & 0xFF;
        long fromLinkSeq = body.getLong();
        long toLinkSeq = body.getLong();
        int maxBytes = body.getInt();
        int maxRecords = body.getInt();
        int byteLimit = maxBytes <= 0 ? MAX_READ_RESPONSE_BYTES
                : Math.min(maxBytes, MAX_READ_RESPONSE_BYTES);
        int recordLimit = maxRecords <= 0 ? DEFAULT_READ_RECORDS : maxRecords;
        SeqRecordStore.ReadResult read = store.readByLinkSeq(module, linkType,
                fromLinkSeq, toLinkSeq, byteLimit, recordLimit);
        respondRead(message.correlationId(), read);
    }

    private SeqRecordStore.ReadResult readResult(ControlMessage message, boolean byLogSeq) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        long from = body.getLong();
        int maxBytes = body.getInt();
        int maxRecords = body.getInt();
        int byteLimit = maxBytes <= 0 ? MAX_READ_RESPONSE_BYTES
                : Math.min(maxBytes, MAX_READ_RESPONSE_BYTES);
        int recordLimit = maxRecords <= 0 ? DEFAULT_READ_RECORDS : maxRecords;
        return byLogSeq
                ? store.readRawByLogSeq(module, from, byteLimit, recordLimit)
                : store.readRaw(module, from, byteLimit, recordLimit);
    }

    private void respondRead(long correlationId, SeqRecordStore.ReadResult read) {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        for (byte[] record : read.records()) {
            payload.writeBytes(record);
        }
        // 一个请求一个响应；flags.MORE 表示后面还有记录，客户端用新游标继续读。
        sendReadResponse(correlationId, payload.toByteArray(), read.hasMore());
    }

    private void sendReadResponse(long correlationId, byte[] body, boolean more) {
        offerResponse(ControlMessageCodec.encode(new ControlMessage(
                MsgType.READ_RESP.id(), more ? 1 : 0, 0, correlationId, body)));
    }

    private void handleHealth(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        long maxOpSeq = store.maxOpSeq(module);
        offerResponse(ControlMessageCodec.encode(new ControlMessage(
                MsgType.HEALTH_RESP.id(), 0, 0, message.correlationId(),
                ServerMessages.healthResp(3, maxOpSeq, maxOpSeq, 0, 0))));
    }

    private void handleLookup(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        int linkType = body.get() & 0xFF;
        LinkType.fromId(linkType);
        long linkSeq = body.getLong();
        byte[] record = store.lookup(module, linkType, linkSeq);
        long opSeq = record == null ? 0 : WalRecordCodec.decode(record).opSeq();
        offerResponse(ControlMessageCodec.encode(new ControlMessage(
                MsgType.LOOKUP_RESP.id(), 0, 0, message.correlationId(),
                ServerMessages.lookupResp(opSeq, record))));
    }

    private void offerResponse(byte[] response) {
        UnsafeBuffer buffer = new UnsafeBuffer(response);
        long deadline = System.nanoTime() + QUERY_OFFER_TIMEOUT_NANOS;
        long result = responsePublication.offer(buffer, 0, response.length);
        while (result == Publication.BACK_PRESSURED || result == Publication.ADMIN_ACTION
                || result == Publication.NOT_CONNECTED) {
            if (System.nanoTime() >= deadline) {
                log.debug("seq-receiver watermark response not delivered: result={}", result);
                return;
            }
            LockSupport.parkNanos(QUERY_RETRY_NANOS);
            result = responsePublication.offer(buffer, 0, response.length);
        }
        if (result < 0) {
            log.debug("seq-receiver watermark response failed: result={}", result);
        }
    }

    @Override
    public void close() {
        running.set(false);
        pollThread.interrupt();
        try {
            pollThread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (pollThread.isAlive()) {
            pollThread.interrupt();
        }
        // 先停 ingest 再停刷盘：最后一批记录的持久化由 store.close() 里的 force 完成。
        flushThread.interrupt();
        try {
            flushThread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        orderAppendSubscription.close();
        accountAppendSubscription.close();
        querySubscription.close();
        responsePublication.close();
        store.close();
    }
}
