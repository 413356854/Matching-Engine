package com.me.aeron;

import com.me.metrics.QueueBacklogStats;
import com.me.seq.protocol.ControlMessage;
import com.me.seq.protocol.ControlMessageCodec;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.MsgType;
import com.me.seq.protocol.OrderIndexPage;
import com.me.seq.protocol.OrderWalIndexEntry;
import com.me.seq.protocol.WalRecordCodec;
import com.me.seq.protocol.WalRecordPage;
import com.me.seq.server.ServerMessages;
import io.aeron.FragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.Header;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * 序列号模块的持久化水位查询客户端。
 *
 * <p>序列号模块独立部署（{@code SeqReceiverMain}），本类只通过 Aeron
 * {@code WATERMARK_REQ}（2005）/ 响应（2006）查询；水位在记录写入页缓存后立即前进，
 * 不等待序列号模块的 fsync。
 *
 * <p>{@link #durableLinkSeq} 只查询一次并返回当前水位；是否覆盖目标 linkSeq、
 * 未覆盖时的重试与超时由调用方（committer）负责。
 *
 * <p>phase=56：晚于 media driver（55），早于 Kafka 消费者（100）。
 */
@Component
public final class SeqWatermarkClient implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SeqWatermarkClient.class);

    private static final long QUERY_TIMEOUT_MS = 2_000;
    /** 等待 flusher 建立读索引；刷盘周期 500ms，轮询间隔取 100ms。 */
    private static final long LINK_INDEX_TIMEOUT_MS = 60_000;
    private static final long LINK_INDEX_RETRY_PARK_NANOS = 100_000_000L;

    private final AeronMediaDriver mediaDriver;
    private final AeronProperties properties;
    private final QueueBacklogStats queues;
    private final AtomicLong correlation = new AtomicLong();
    private final Map<Long, CompletableFuture<ControlMessage>> pending =
            new ConcurrentHashMap<>();

    private volatile Publication queryPublication;
    private volatile Subscription responseSubscription;
    private volatile Thread pollerThread;
    private volatile boolean running;

    public SeqWatermarkClient(AeronMediaDriver mediaDriver, AeronProperties properties,
                              QueueBacklogStats queues) {
        this.mediaDriver = mediaDriver;
        this.properties = properties;
        this.queues = queues;
    }

    /**
     * 读取 (module, linkType) 当前已写入 WAL 页缓存的最大链路序号；不等待 fsync。
     * 查询失败返回 0。
     */
    public long durableLinkSeq(ModuleId module, int linkType) {
        ControlMessage response = request(MsgType.WATERMARK_REQ,
                ServerMessages.watermarkReq((byte) module.id(), (byte) linkType));
        if (response == null) {
            return 0;
        }
        long durableLinkSeq = ServerMessages.wrap(response.body()).getLong();
        return durableLinkSeq;
    }

    /**
     * 等待一条链路记录进入序列号模块的**读索引**（fsync 完成后由 flusher 建立）。
     *
     * <p>按 linkSeq 区间读取（{@code readLinkRange} / {@code readByOpSeqPage}）走的是
     * 刷盘后建立的索引。恢复期需要「刚补写的记录立刻可被队列同步读到」时用本方法，
     * 等待粒度由 flusher 的 500ms 周期决定。
     */
    public void awaitLinkIndexed(ModuleId module, LinkType linkType, long linkSeq) {
        if (linkSeq <= 0) {
            return;
        }
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(LINK_INDEX_TIMEOUT_MS);
        while (true) {
            if (lookup(module, linkType.id(), linkSeq) != null) {
                return;
            }
            if (!running) {
                throw new IllegalStateException("seq watermark client stopped while waiting "
                        + "for indexed link: module=" + module + ", linkType=" + linkType
                        + ", linkSeq=" + linkSeq);
            }
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("seq module did not index link before timeout: "
                        + "module=" + module + ", linkType=" + linkType
                        + ", linkSeq=" + linkSeq);
            }
            LockSupport.parkNanos(LINK_INDEX_RETRY_PARK_NANOS);
        }
    }

    /**
     * 与 {@link #durableLinkSeq} 相同，但查询失败直接抛错。
     *
     * <p>用于「必须先知道最终序号才能写 WAL」的发送方（admin 充提）：失败返回 0 会让
     * 调用方复用已经分配过的 linkSeq，必须显式失败。
     */
    public long durableLinkSeqStrict(ModuleId module, int linkType) {
        ControlMessage response = request(MsgType.WATERMARK_REQ,
                ServerMessages.watermarkReq((byte) module.id(), (byte) linkType));
        if (response == null) {
            throw new IllegalStateException("seq module watermark query failed: module="
                    + module + ", linkType=" + linkType);
        }
        return ServerMessages.wrap(response.body()).getLong();
    }

    /**
     * 按写入顺序读取模块记录（WAL 字节），从 logSeq >= fromLogSeq 开始；返回空列表表示
     * 没有更多记录。
     *
     * <p>用 logSeq 而不是 opSeq 作为翻页游标：同一输入可能产生多条 WAL 记录（例如账户的
     * apply-order + freeze-ack），它们共享 opSeq；logSeq 由序列号模块按写入顺序分配，
     * 严格递增且唯一。
     */
    public List<byte[]> readRaw(ModuleId module, long fromLogSeq, int maxBytes, int maxRecords) {
        List<byte[]> records = new ArrayList<>();
        long from = fromLogSeq;
        while (true) {
            ControlMessage response = request(MsgType.READ_LOG_REQ,
                    ServerMessages.readLogReq((byte) module.id(), from, maxBytes, maxRecords));
            if (response == null) {
                throw new IllegalStateException("sequence module read failed: module=" + module
                        + ", fromLogSeq=" + from);
            }
            byte[] data = response.body();
            int offset = 0;
            long lastLogSeq = from - 1;
            while (offset < data.length) {
                byte[] remaining = Arrays.copyOfRange(data, offset, data.length);
                int total = WalRecordCodec.totalLength(remaining);
                byte[] record = Arrays.copyOf(remaining, total);
                records.add(record);
                lastLogSeq = WalRecordCodec.decode(record).logSeq();
                offset += total;
            }
            if ((response.flags() & 1) == 0) {
                break;
            }
            if (lastLogSeq < from) {
                break;
            }
            from = lastLogSeq + 1;
        }
        return records;
    }

    /**
     * 按 opSeq 升序读取模块 WAL 中 {@code opSeq >= fromOpSeq} 的**一页**记录。
     *
     * <p>单次最多返回 {@code maxRecords} 条 / {@code maxBytes} 字节；同一 opSeq 的
     * 多条记录（例如账户的 APPLY_ORDER journal + 冻结回执）由序列号模块整组返回，
     * 不会拆到两页。调用方按 {@link WalRecordPage#hasMore()} 用
     * {@code lastOpSeq + 1} 继续读下一页，逐页回放，不堆积整段 WAL。
     * 快照恢复从 {@code snapshotSeq + 1} 开始调用，不传入 0 做全量加载。
     */
    public WalRecordPage readByOpSeqPage(ModuleId module, long fromOpSeq, int maxBytes,
                                         int maxRecords) {
        ControlMessage response = request(MsgType.READ_REQ,
                ServerMessages.readReq((byte) module.id(), fromOpSeq, maxBytes, maxRecords));
        if (response == null) {
            throw new IllegalStateException("sequence module opSeq read failed: module="
                    + module + ", fromOpSeq=" + fromOpSeq);
        }
        byte[] data = response.body();
        List<byte[]> records = new ArrayList<>();
        int offset = 0;
        long lastOpSeq = fromOpSeq - 1;
        while (offset < data.length) {
            byte[] remaining = Arrays.copyOfRange(data, offset, data.length);
            int total = WalRecordCodec.totalLength(remaining);
            byte[] record = Arrays.copyOf(remaining, total);
            records.add(record);
            lastOpSeq = WalRecordCodec.decode(record).opSeq();
            offset += total;
        }
        return new WalRecordPage(records, (response.flags() & 1) != 0, lastOpSeq);
    }

    /**
     * 按链路参数块读取 {@code [fromLinkSeq, toLinkSeq]} 闭区间内的记录。
     *
     * <p>序列号模块按 linkSeq 区间定位发送方链路文件（例如
     * {@code order/order-freeze-1-1000.log}），只打开覆盖该区间的文件；用于账户
     * journal 回放时按 linkSeq 取回原始账单参数。
     */
    public List<byte[]> readLinkRange(ModuleId module, LinkType linkType, long fromLinkSeq,
                                      long toLinkSeq, int maxBytes, int maxRecords) {
        List<byte[]> records = new ArrayList<>();
        long from = fromLinkSeq;
        while (from <= toLinkSeq) {
            ControlMessage response = request(MsgType.READ_LINK_REQ,
                    ServerMessages.readLinkReq((byte) module.id(), (byte) linkType.id(),
                            from, toLinkSeq, maxBytes, maxRecords));
            if (response == null) {
                throw new IllegalStateException("sequence module link read failed: module="
                        + module + ", linkType=" + linkType + ", fromLinkSeq=" + from);
            }
            byte[] data = response.body();
            int offset = 0;
            long lastLinkSeq = from - 1;
            while (offset < data.length) {
                byte[] remaining = Arrays.copyOfRange(data, offset, data.length);
                int total = WalRecordCodec.totalLength(remaining);
                byte[] record = Arrays.copyOf(remaining, total);
                records.add(record);
                lastLinkSeq = WalRecordCodec.decode(record).linkSeq();
                offset += total;
            }
            if ((response.flags() & 1) == 0) {
                break;
            }
            if (lastLinkSeq < from) {
                break;
            }
            from = lastLinkSeq + 1;
        }
        return records;
    }

    /**
     * 按 opSeq 读取 ORDER 输入索引（order/order-opseq-*）的一页。
     *
     * <p>同一 opSeq 的多行（journal + 完成记录）整组返回，分页不拆组；调用方用
     * {@code lastOpSeq + 1} 续读。
     */
    public OrderIndexPage readOrderIndexPage(long fromOpSeq, int maxBytes, int maxRecords) {
        ControlMessage response = request(MsgType.READ_ORDER_INDEX_REQ,
                ServerMessages.readOrderIndexReq((byte) ModuleId.ORDER.id(), fromOpSeq,
                        maxBytes, maxRecords));
        if (response == null) {
            throw new IllegalStateException(
                    "sequence module order index read failed: fromOpSeq=" + fromOpSeq);
        }
        byte[] data = response.body();
        if (data.length % OrderWalIndexEntry.ENTRY_BYTES != 0) {
            throw new IllegalStateException(
                    "order index response length invalid: " + data.length);
        }
        List<OrderWalIndexEntry> entries = new ArrayList<>(
                data.length / OrderWalIndexEntry.ENTRY_BYTES);
        for (int offset = 0; offset < data.length; offset += OrderWalIndexEntry.ENTRY_BYTES) {
            entries.add(OrderWalIndexEntry.decode(data, offset));
        }
        boolean hasMore = (response.flags() & 1) != 0;
        long lastOpSeq = entries.isEmpty() ? fromOpSeq - 1
                : entries.get(entries.size() - 1).opSeq();
        return new OrderIndexPage(entries, hasMore, lastOpSeq);
    }

    /**
     * 该模块已持久化的最大 opSeq。
     *
     * <p>查询失败（超时 / 序列号模块不可用）直接抛异常，<b>不再返回 0 默认值</b>：0
     * 只能表示“查询成功且该模块还没有任何记录”。调用方不能把查询失败当成 WAL 为空 /
     * 被 reset，否则会做出错误的恢复决策。
     */
    public long maxOpSeq(ModuleId module) {
        ControlMessage response = request(MsgType.HEALTH_REQ,
                ServerMessages.healthReq((byte) module.id()));
        if (response == null) {
            throw new IllegalStateException(
                    "seq module maxOpSeq query failed: module=" + module);
        }
        ByteBuffer body = ServerMessages.wrap(response.body());
        body.get();
        return body.getLong();
    }

    /** 按 (module, linkType, linkSeq) 查找一条记录；不存在返回 null。 */
    public byte[] lookup(ModuleId module, int linkType, long linkSeq) {
        ControlMessage response = request(MsgType.LOOKUP_REQ,
                ServerMessages.lookupReq((byte) module.id(), (byte) linkType, linkSeq));
        if (response == null) {
            return null;
        }
        ByteBuffer body = ServerMessages.wrap(response.body());
        body.getLong();
        boolean found = (body.get() & 0xFF) == 1;
        if (!found) {
            return null;
        }
        byte[] record = new byte[body.remaining()];
        body.get(record);
        return record;
    }

    private ControlMessage request(MsgType type, byte[] body) {
        Publication publication = queryPublication;
        if (!running || publication == null) {
            return null;
        }
        long correlationId = correlation.incrementAndGet();
        CompletableFuture<ControlMessage> future = new CompletableFuture<>();
        pending.put(correlationId, future);
        try {
            byte[] message = ControlMessageCodec.encode(ServerMessages.control(
                    type, 0, correlationId, body));
            UnsafeBuffer buffer = new UnsafeBuffer(message);
            long offer = publication.offer(buffer, 0, message.length);
            if (offer < 0) {
                return null;
            }
            return future.get(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for seq module response",
                    e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("seq module request failed", e.getCause());
        } finally {
            pending.remove(correlationId);
        }
    }

    private void pollLoop() {
        FragmentAssembler assembler = new FragmentAssembler(this::onResponse);
        IdleStrategy idleStrategy = AeronIdleStrategies.create(properties);
        while (running) {
            try {
                int fragments = responseSubscription.poll(assembler, 16);
                if (fragments > 0) {
                    idleStrategy.reset();
                } else {
                    idleStrategy.idle();
                }
            } catch (RuntimeException e) {
                if (running) {
                    log.error("seq watermark response poll failed", e);
                }
                idleStrategy.idle();
            }
        }
    }

    private void onResponse(DirectBuffer buffer, int offset, int length, Header header) {
        try {
            byte[] data = new byte[length];
            buffer.getBytes(offset, data);
            ControlMessage message = ControlMessageCodec.decode(data);
            CompletableFuture<ControlMessage> future = pending.get(message.correlationId());
            if (future != null) {
                future.complete(message);
            }
        } catch (RuntimeException e) {
            log.error("failed to decode seq module response: length={}", length, e);
        }
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        queryPublication = mediaDriver.aeron().addPublication(
                properties.channel(), properties.seqQueryStreamId());
        responseSubscription = mediaDriver.aeron().addSubscription(
                properties.channel(), properties.seqQueryResponseStreamId());
        queues.registerPublication(QueueBacklogStats.AERON_SEQ_QUERY, queryPublication);
        queues.registerSubscription(QueueBacklogStats.AERON_SEQ_QUERY_RESP,
                responseSubscription);
        running = true;
        Thread thread = new Thread(this::pollLoop, "seq-watermark-response-poller");
        thread.setDaemon(true);
        pollerThread = thread;
        thread.start();
        log.debug("seq watermark client started: channel={}, queryStream={}, responseStream={}",
                properties.channel(), properties.seqQueryStreamId(),
                properties.seqQueryResponseStreamId());
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        Subscription subscription = responseSubscription;
        Publication publication = queryPublication;
        responseSubscription = null;
        queryPublication = null;
        if (subscription != null) {
            subscription.close();
        }
        if (publication != null) {
            publication.close();
        }
        Thread thread = pollerThread;
        pollerThread = null;
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(TimeUnit.SECONDS.toMillis(5));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        log.debug("seq watermark client stopped");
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
