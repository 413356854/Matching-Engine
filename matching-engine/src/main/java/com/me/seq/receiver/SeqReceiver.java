package com.me.seq.receiver;

import com.me.seq.protocol.ControlMessage;
import com.me.seq.protocol.ControlMessageCodec;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.MsgType;
import com.me.seq.protocol.OrderIndexPage;
import com.me.seq.protocol.OrderWalIndexEntry;
import com.me.seq.protocol.RawWalRecord;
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
    /** 关闭前排空 append 订阅的最长时间（把已 publish、未被 poll 的尾部帧写进 WAL）。 */
    private static final long DRAIN_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(2);
    /**
     * 排空的静默窗口：Aeron 投递是异步的，一次 poll 返回 0 不代表没有后续帧。
     * 连续这么长时间没有新 fragment 才认为排空完成。
     */
    private static final long DRAIN_QUIET_NANOS = TimeUnit.MILLISECONDS.toNanos(50);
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
    /** close 幂等：shutdown hook 与显式 stop 可能都会调用 close()。 */
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Thread pollThread;
    private final Thread flushThread;
    private final List<RawWalRecord> pendingAppends = new ArrayList<>(APPEND_FRAGMENT_LIMIT);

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
                    work += store.appendRawBatch(pendingAppends);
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
            // 一次拷贝保留完整帧；写盘时只 patch logSeq + CRC，不再 decode→encode。
            // Aeron term buffer 在 poll 返回后可能被复用，不能跨 appendBatch 持有视图。
            byte[] frame = new byte[length];
            buffer.getBytes(offset, frame, 0, length);
            pendingAppends.add(RawWalRecord.parse(frame));
        } catch (RuntimeException e) {
            log.error("failed to parse seq-receiver append frame: length={}", length, e);
        }
    }

    /**
     * 把 Aeron {@link DirectBuffer} 的 [offset, offset+length) 映射成只读 ByteBuffer 视图，
     * 不复制。buffer 实现不支持 byteBuffer() 时返回 null。
     *
     * <p>在线 append 路径现在直接拷贝整帧后走 {@link RawWalRecord#parse(byte[])}；
     * 本方法保留给需要零拷贝解析的调用方 / 测试。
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
                case READ_ORDER_INDEX_REQ -> handleReadOrderIndex(message);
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

    /** 读取 ORDER 输入索引：order/order-opseq-*，一页按 opSeq 分组返回。 */
    private void handleReadOrderIndex(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        long fromOpSeq = body.getLong();
        int maxBytes = body.getInt();
        int maxRecords = body.getInt();
        if (module != ModuleId.ORDER) {
            sendReadResponse(message.correlationId(), new byte[0], false);
            return;
        }
        int byteLimit = maxBytes <= 0 ? MAX_READ_RESPONSE_BYTES
                : Math.min(maxBytes, MAX_READ_RESPONSE_BYTES);
        int recordLimit = maxRecords <= 0 ? DEFAULT_READ_RECORDS : maxRecords;
        OrderIndexPage page = store.readOrderIndex(fromOpSeq, byteLimit, recordLimit);
        ByteArrayOutputStream payload = new ByteArrayOutputStream(
                page.entries().size() * OrderWalIndexEntry.ENTRY_BYTES);
        for (OrderWalIndexEntry entry : page.entries()) {
            payload.writeBytes(entry.encode());
        }
        sendReadResponse(message.correlationId(), payload.toByteArray(), page.hasMore());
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
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        boolean wasRunning = running.getAndSet(false);
        // 不立即 interrupt poll 线程：它可能正在 appendRawBatch 写 WAL，interrupt 会按
        // NIO 语义关闭 FileChannel，让已经 poll 出来的帧写盘失败（且无法再 drain 回来）。
        // poll 是非阻塞的，running=false 后最多再完成当前一轮 append 就会退出。
        try {
            pollThread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (pollThread.isAlive()) {
            log.warn("seq-receiver poll thread did not stop in 5s; interrupting");
            pollThread.interrupt();
            try {
                pollThread.join(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        // 优雅停机：把已 publish、但还没被 poll 的尾部帧排空写进 WAL。
        // 业务进程崩溃时由 driver 存活 + receiver 继续 poll 覆盖；这里覆盖 seq 自身
        // 优雅停止的路径。使用有界 drain，避免上游仍在发送时无限等待。
        int drained = wasRunning ? drainAppendSubscriptions() : 0;
        if (drained > 0) {
            log.debug("seq-receiver drained {} append frame(s) before close", drained);
        }
        // 先停 ingest 再停刷盘：最后一批记录的持久化由 store.close() 里的 force 完成。
        // 不立即 interrupt：flusher 可能正在 FileChannel.force()，interrupt 会按 NIO
        // 语义关闭通道。它每 500ms 检查一次 running，等它自然退出；超时才 interrupt。
        try {
            flushThread.join(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (flushThread.isAlive()) {
            flushThread.interrupt();
            try {
                flushThread.join(3000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        orderAppendSubscription.close();
        accountAppendSubscription.close();
        adminAppendSubscription.close();
        querySubscription.close();
        responsePublication.close();
        store.close();
    }

    /**
     * 关闭前排空三条 append 订阅：把 subscription 中已到达的 fragment 全部 poll 出来，
     * 按原 {@link #onAppend} 路径写入 {@link SeqRecordStore}。
     *
     * <p>必须在 poll 线程 join 之后调用（同一 {@link #pendingAppends} 只允许单线程访问）。
     * 有界：最多 {@link #DRAIN_TIMEOUT_NANOS}；连续 {@link #DRAIN_QUIET_NANOS} 没有
     * 新 fragment 才认为排空完成（Aeron 投递是异步的，一次 poll 为空不代表没有后续帧）。
     * 上游仍在持续发送时超时退出并告警，剩余帧由业务侧重发 / 重连机制处理。
     *
     * @return 本次补写的记录数
     */
    private int drainAppendSubscriptions() {
        FragmentAssembler assembler = new FragmentAssembler(this::onAppend);
        long deadline = System.nanoTime() + DRAIN_TIMEOUT_NANOS;
        long lastActivity = System.nanoTime();
        int total = 0;
        while (System.nanoTime() < deadline) {
            pendingAppends.clear();
            int fragments = 0;
            fragments += orderAppendSubscription.poll(assembler, APPEND_FRAGMENT_LIMIT);
            fragments += accountAppendSubscription.poll(assembler, APPEND_FRAGMENT_LIMIT);
            fragments += adminAppendSubscription.poll(assembler, APPEND_FRAGMENT_LIMIT);
            if (!pendingAppends.isEmpty()) {
                try {
                    store.appendRawBatch(pendingAppends);
                    total += pendingAppends.size();
                } catch (IOException e) {
                    log.error("seq-receiver drain append failed", e);
                    return total;
                }
            }
            long now = System.nanoTime();
            if (fragments > 0) {
                lastActivity = now;
                continue;
            }
            if (now - lastActivity >= DRAIN_QUIET_NANOS) {
                return total;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
        log.warn("seq-receiver drain timed out after {}ms; frames still in Aeron are not persisted",
                TimeUnit.NANOSECONDS.toMillis(DRAIN_TIMEOUT_NANOS));
        return total;
    }
}
