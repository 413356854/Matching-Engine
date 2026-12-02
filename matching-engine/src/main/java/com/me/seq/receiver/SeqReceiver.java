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
import java.util.Set;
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
 * <p>三条订阅：
 * <ul>
 *   <li>order append stream：委托模块的 WAL（ORDER/FREEZE、ORDER/SETTLE），4 字节大端
 *       长度前缀 + {@link WalRecordCodec} 字节；</li>
 *   <li>account append stream：账户模块的 WAL（ACCOUNT/FREEZE_ACK），格式相同；</li>
 *   <li>query stream：控制消息 `WATERMARK_REQ`（module + linkType），回复
 *       `WATERMARK_RESP`（durableLinkSeq）。</li>
 * </ul>
 *
 * <p>append 记录先写入页缓存，写完后立即推进 (module, linkType) 水位；刷盘每 500ms
 * 节流一次，只决定读取可见性与重启恢复窗口，不再阻塞水位查询。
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
    private static final long FORCE_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(500);
    private static final int MAX_READ_RESPONSE_BYTES = 2 * 1024 * 1024;
    private static final int DEFAULT_READ_RECORDS = 1_000;
    private static final long QUERY_OFFER_TIMEOUT_NANOS = TimeUnit.MILLISECONDS.toNanos(500);
    private static final long QUERY_RETRY_NANOS = TimeUnit.MICROSECONDS.toNanos(50);

    private final SeqRecordStore store;
    private final Subscription orderAppendSubscription;
    private final Subscription accountAppendSubscription;
    private final Subscription querySubscription;
    private final Publication responsePublication;
    private final AtomicBoolean running = new AtomicBoolean();
    private final Thread pollThread;
    private final List<WalRecord> pendingAppends = new ArrayList<>(APPEND_FRAGMENT_LIMIT);

    public SeqReceiver(io.aeron.Aeron aeron,
                       Path walDir,
                       String channel,
                       int orderAppendStreamId,
                       int accountAppendStreamId,
                       int queryStreamId,
                       int responseStreamId,
                       Set<ModuleId> modules) throws IOException {
        this.store = new SeqRecordStore(walDir, modules);
        this.orderAppendSubscription = aeron.addSubscription(channel, orderAppendStreamId);
        this.accountAppendSubscription = aeron.addSubscription(channel, accountAppendStreamId);
        this.querySubscription = aeron.addSubscription(channel, queryStreamId);
        this.responsePublication = aeron.addPublication(channel, responseStreamId);
        this.pollThread = new Thread(this::pollLoop, "seq-receiver-poll");
        this.pollThread.setDaemon(true);
    }

    public void start() {
        if (running.compareAndSet(false, true)) {
            pollThread.start();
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
        long lastForceNanos = System.nanoTime();
        boolean unflushed = false;
        while (running.get()) {
            int work = 0;
            try {
                pendingAppends.clear();
                work += orderAppendSubscription.poll(appendAssembler, APPEND_FRAGMENT_LIMIT);
                work += accountAppendSubscription.poll(appendAssembler, APPEND_FRAGMENT_LIMIT);
                if (!pendingAppends.isEmpty()) {
                    int written = store.appendBatch(pendingAppends);
                    work += written;
                    unflushed |= written > 0;
                    pendingAppends.clear();
                }
                // 刷盘节流：两次刷盘至少间隔 500ms；没有待刷盘记录时不动基准，
                // 空闲后的第一条记录可以立即刷盘。
                if (unflushed
                        && System.nanoTime() - lastForceNanos >= FORCE_INTERVAL_NANOS) {
                    int forced = store.forcePending();
                    if (forced > 0) {
                        work += forced;
                        lastForceNanos = System.nanoTime();
                        unflushed = false;
                    }
                }
                work += querySubscription.poll(queryAssembler, QUERY_FRAGMENT_LIMIT);
            } catch (Throwable t) {
                log.error("seq-receiver poll failed", t);
            }
            idle.idle(work);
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
            byte[] payload = new byte[payloadLength];
            buffer.getBytes(offset + Integer.BYTES, payload);
            pendingAppends.add(WalRecordCodec.decode(payload));
        } catch (RuntimeException e) {
            log.error("failed to decode seq-receiver append frame: length={}", length, e);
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
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        long fromOpSeq = body.getLong();
        int maxBytes = body.getInt();
        int maxRecords = body.getInt();
        int byteLimit = maxBytes <= 0 ? MAX_READ_RESPONSE_BYTES
                : Math.min(maxBytes, MAX_READ_RESPONSE_BYTES);
        int recordLimit = maxRecords <= 0 ? DEFAULT_READ_RECORDS : maxRecords;
        SeqRecordStore.ReadResult read = store.readRaw(module, fromOpSeq, byteLimit,
                recordLimit);
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        for (byte[] record : read.records()) {
            payload.writeBytes(record);
        }
        // 一个请求一个响应；flags.MORE 表示后面还有记录，客户端用 fromOpSeq 继续读。
        sendReadResponse(message.correlationId(), payload.toByteArray(), read.hasMore());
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
        orderAppendSubscription.close();
        accountAppendSubscription.close();
        querySubscription.close();
        responsePublication.close();
        store.close();
    }
}
