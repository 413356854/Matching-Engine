package com.exchange.marketdata.trade;

import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.history.TradeHistoryRecordPool;
import com.exchange.common.rpc.TradeHistoryBatchCodec;
import com.exchange.transport.aeron.AeronIdleStrategies;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;

/**
 * 最近成交队列消费者：订阅每个 Order Slot 的成交历史流
 * {@code order-slot-N-trade-aeron}（默认 Stream 1400+N），解码
 * {@link TradeHistoryBatchCodec} 批次后写入 {@link RecentTradeCache}。
 *
 * <p>该流本来就是 Order update 线程产生成交后发往 history 的专用 Aeron 队列；本消费者作为
 * 额外的只读订阅者（Aeron 同一 Stream 支持多订阅者扇出），不改变 Order 的发布逻辑，也不写
 * 任何数据库。marketdata 服务用它支撑 {@code GET /api/marketdata/trades}，websocket 服务
 * 用它把最新成交随盘口帧推送。</p>
 *
 * <p>单个线程轮询全部 Slot 的订阅；每条消息都经 {@link FragmentAssembler} 重组分片。
 * 非法消息只计数并记录日志，不中断消费线程。</p>
 */
public final class TradeStreamConsumer implements AutoCloseable {

    private static final Logger LOG = System.getLogger(TradeStreamConsumer.class.getName());
    private static final int POLL_FRAGMENTS = 256;

    private final Subscription[] subscriptions;
    private final FragmentAssembler[] assemblers;
    private final RecentTradeCache cache;
    /** 单线程消费（marketdata-trade-consumer）：启动预建记录池，按批复用记录实例。 */
    private final TradeHistoryRecordPool recordPool =
            new TradeHistoryRecordPool(TradeHistoryBatchCodec.MAX_RECORDS);
    private final List<TradeHistoryRecord> batchRecords =
            new ArrayList<>(TradeHistoryBatchCodec.MAX_RECORDS);
    /** payload 复用缓冲（单帧最大 61,014 B）；超长异常帧时按需扩容。 */
    private byte[] payloadBuffer = new byte[TradeHistoryBatchCodec.MAX_ENVELOPE_LENGTH];
    private final Thread thread;
    private final AtomicLong batches = new AtomicLong();
    private final AtomicLong records = new AtomicLong();
    private final AtomicLong decodeErrors = new AtomicLong();
    private volatile boolean running = true;

    public TradeStreamConsumer(
            Aeron aeron, String channel, int[] streamIds, RecentTradeCache cache) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (channel == null || channel.isBlank()) {
            throw new IllegalArgumentException("channel must not be blank");
        }
        if (streamIds == null || streamIds.length == 0) {
            throw new IllegalArgumentException("streamIds must not be empty");
        }
        if (cache == null) {
            throw new IllegalArgumentException("cache must not be null");
        }
        this.cache = cache;
        this.subscriptions = new Subscription[streamIds.length];
        this.assemblers = new FragmentAssembler[streamIds.length];
        try {
            for (int slot = 0; slot < streamIds.length; slot++) {
                final int expectedSlot = slot;
                subscriptions[slot] = aeron.addSubscription(channel, streamIds[slot]);
                assemblers[slot] = new FragmentAssembler(
                        (buffer, offset, length, header) ->
                                onBatch(expectedSlot, buffer, offset, length));
            }
        } catch (RuntimeException e) {
            closeSubscriptions();
            throw e;
        }
        this.thread = new Thread(this::run, "marketdata-trade-consumer");
        this.thread.setDaemon(true);
    }

    public void start() {
        thread.start();
    }

    private void run() {
        IdleStrategy idle = AeronIdleStrategies.create();
        while (running) {
            int fragments = 0;
            for (int slot = 0; slot < subscriptions.length && running; slot++) {
                try {
                    fragments += subscriptions[slot].poll(assemblers[slot], POLL_FRAGMENTS);
                } catch (RuntimeException e) {
                    if (running) {
                        decodeErrors.incrementAndGet();
                        LOG.log(Level.ERROR,
                                "recent trade consumer poll failed: slot={0}", slot, e);
                    }
                    break;
                }
            }
            idle.idle(fragments);
        }
    }

    private void onBatch(int expectedSlot, DirectBuffer buffer, int offset, int length) {
        if (length <= 0) {
            return;
        }
        if (length > payloadBuffer.length) {
            payloadBuffer = new byte[length];
        }
        buffer.getBytes(offset, payloadBuffer, 0, length);
        int slot;
        try {
            slot = TradeHistoryBatchCodec.decodeInto(
                    payloadBuffer, length, batchRecords, recordPool);
        } catch (RuntimeException e) {
            batchRecords.clear();
            recordPool.reset();
            decodeErrors.incrementAndGet();
            LOG.log(Level.ERROR,
                    "recent trade consumer: invalid batch on slot {0}", expectedSlot, e);
            return;
        }
        try {
            if (slot != expectedSlot) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.WARNING,
                        "recent trade consumer: batch slot mismatch expected={0} actual={1}",
                        expectedSlot, slot);
                return;
            }
            cache.add(batchRecords);
            batches.incrementAndGet();
            records.addAndGet(batchRecords.size());
        } catch (RuntimeException e) {
            decodeErrors.incrementAndGet();
            LOG.log(Level.ERROR,
                    "recent trade consumer: cache add failed on slot {0}", expectedSlot, e);
        } finally {
            // cache.add 只把字段写入原始类型环形缓冲，不保留 TradeHistoryRecord 引用，整批归还池。
            batchRecords.clear();
            recordPool.reset();
        }
    }

    public long batchesReceived() {
        return batches.get();
    }

    public long recordsReceived() {
        return records.get();
    }

    public long decodeErrors() {
        return decodeErrors.get();
    }

    /** 供 marketdata / websocket 服务 HTTP 观测消费进度。 */
    public String statusJson() {
        return "{\"batches\":" + batches.get()
                + ",\"records\":" + records.get()
                + ",\"decodeErrors\":" + decodeErrors.get() + "}";
    }

    private void closeSubscriptions() {
        for (Subscription subscription : subscriptions) {
            if (subscription == null) {
                continue;
            }
            try {
                subscription.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
    }

    @Override
    public void close() {
        if (!running) {
            return;
        }
        running = false;
        try {
            thread.join(3_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        closeSubscriptions();
    }
}
