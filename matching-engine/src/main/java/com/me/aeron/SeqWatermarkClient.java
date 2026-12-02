package com.me.aeron;

import com.me.metrics.QueueBacklogStats;
import com.me.seq.protocol.ControlMessage;
import com.me.seq.protocol.ControlMessageCodec;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.MsgType;
import com.me.seq.protocol.WalRecordCodec;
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

    /** 按写入顺序读取模块记录（WAL 字节）；返回空列表表示没有更多记录。 */
    public List<byte[]> readRaw(ModuleId module, long fromOpSeq, int maxBytes, int maxRecords) {
        List<byte[]> records = new ArrayList<>();
        long from = fromOpSeq;
        while (true) {
            ControlMessage response = request(MsgType.READ_REQ,
                    ServerMessages.readReq((byte) module.id(), from, maxBytes, maxRecords));
            if (response == null) {
                throw new IllegalStateException("sequence module read failed: module=" + module
                        + ", fromOpSeq=" + from);
            }
            byte[] data = response.body();
            int offset = 0;
            long lastOpSeq = from - 1;
            while (offset < data.length) {
                byte[] remaining = Arrays.copyOfRange(data, offset, data.length);
                int total = WalRecordCodec.totalLength(remaining);
                byte[] record = Arrays.copyOf(remaining, total);
                records.add(record);
                lastOpSeq = WalRecordCodec.decode(record).opSeq();
                offset += total;
            }
            if ((response.flags() & 1) == 0) {
                break;
            }
            if (lastOpSeq < from) {
                break;
            }
            from = lastOpSeq + 1;
        }
        return records;
    }

    /** 该模块已持久化的最大 opSeq；查询失败返回 0。 */
    public long maxOpSeq(ModuleId module) {
        ControlMessage response = request(MsgType.HEALTH_REQ,
                ServerMessages.healthReq((byte) module.id()));
        if (response == null) {
            return 0;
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
