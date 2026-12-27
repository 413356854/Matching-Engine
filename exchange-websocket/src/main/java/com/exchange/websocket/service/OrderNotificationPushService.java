package com.exchange.websocket.service;

import com.exchange.common.notify.OrderNotificationRecord;
import com.exchange.common.time.HighResClock;
import com.exchange.websocket.vo.OrderNotificationMessage;
import io.netty.channel.Channel;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 委托通知分发：消费队列解码出的每条通知按 userId 查找 websocket 订阅。
 *
 * <p>判断有订阅该 userId 的连接才序列化并发送通知；没有任何订阅用户时直接丢弃（只计数），
 * 不构造消息、不保留历史。同一 userId 的多个连接共享同一份序列化 JSON。</p>
 *
 * <p>延迟口径：{@code notifiedAtMicros} 取推送时刻的高精度 epoch 微秒；
 * {@code latencyMicros = notifiedAtMicros - submittedAtMicros} 表示用户下单到收到状态通知的
 * 服务器侧耗时，不包含历史/持久化落库。</p>
 */
public final class OrderNotificationPushService {

    private static final Logger LOG =
            System.getLogger(OrderNotificationPushService.class.getName());

    private final OrderBookSubscriptionRegistry registry;
    private final OrderBookMessageCodec codec;
    private final SymbolDirectory symbols;
    private final OrderBookSessionSender sender;
    private final AtomicLong received = new AtomicLong();
    private final AtomicLong notified = new AtomicLong();
    private final AtomicLong discarded = new AtomicLong();
    private final AtomicLong framesSent = new AtomicLong();
    private final AtomicLong encodeErrors = new AtomicLong();
    private final AtomicLong totalLatencyMicros = new AtomicLong();
    private final AtomicLong maxLatencyMicros = new AtomicLong();
    private volatile int lastSlot = -1;
    private volatile long lastPosition = -1L;
    private volatile long lastOrderId = -1L;
    private volatile long lastUserId = -1L;
    private volatile long lastLatencyMicros = -1L;

    public OrderNotificationPushService(
            OrderBookSubscriptionRegistry registry,
            OrderBookMessageCodec codec,
            SymbolDirectory symbols,
            OrderBookSessionSender sender) {
        if (registry == null || codec == null || symbols == null || sender == null) {
            throw new IllegalArgumentException(
                    "order notification push dependencies must not be null");
        }
        this.registry = registry;
        this.codec = codec;
        this.symbols = symbols;
        this.sender = sender;
    }

    /** 处理一条通知：有订阅用户则推送，没有订阅直接丢弃。 */
    public void dispatch(int slot, long position, OrderNotificationRecord record) {
        if (record == null) {
            return;
        }
        received.incrementAndGet();
        List<Channel> channels = registry.orderSubscribers(record.userId());
        if (channels.isEmpty()) {
            discarded.incrementAndGet();
            return;
        }
        long nowNanos = HighResClock.monotonicNanos();
        long latencyMicros;
        long notifiedAtMicros;
        if (record.submittedAtNanos() > 0L) {
            // 同主机跨进程直接比较 Gateway 与 websocket 的 System.nanoTime()，精度最高。
            latencyMicros = HighResClock.elapsedNanosToMicros(
                    record.submittedAtNanos(), nowNanos);
            long submittedMicros = record.submittedAtMicros() > 0L
                    ? record.submittedAtMicros()
                    : record.updatedAtMicros();
            notifiedAtMicros = submittedMicros + latencyMicros;
        } else {
            // 回退：无单调时间戳（旧消息/备份恢复）时用各自锚定的 epoch 微秒差值。
            notifiedAtMicros = HighResClock.epochMicrosOf(nowNanos);
            long submittedMicros = record.submittedAtMicros() > 0L
                    ? record.submittedAtMicros()
                    : record.updatedAtMicros();
            latencyMicros = HighResClock.elapsedMicros(submittedMicros, notifiedAtMicros);
        }
        String payload;
        try {
            payload = codec.write(OrderNotificationMessage.notification(
                    record, symbols.name(record.symbolId()), notifiedAtMicros, latencyMicros));
        } catch (RuntimeException ex) {
            encodeErrors.incrementAndGet();
            LOG.log(Level.ERROR,
                    "failed to encode order notification: orderId=" + record.orderId(), ex);
            return;
        }
        notified.incrementAndGet();
        totalLatencyMicros.addAndGet(latencyMicros);
        updateMaxLatency(latencyMicros);
        lastSlot = slot;
        lastPosition = position;
        lastOrderId = record.orderId();
        lastUserId = record.userId();
        lastLatencyMicros = latencyMicros;
        for (Channel channel : channels) {
            sender.send(channel, payload);
            framesSent.incrementAndGet();
        }
    }

    private void updateMaxLatency(long latencyMicros) {
        long previous = maxLatencyMicros.get();
        while (latencyMicros > previous
                && !maxLatencyMicros.compareAndSet(previous, latencyMicros)) {
            previous = maxLatencyMicros.get();
        }
    }

    public long lastLatencyMicros() {
        return lastLatencyMicros;
    }

    public long maxLatencyMicros() {
        return maxLatencyMicros.get();
    }

    public double avgLatencyMicros() {
        long count = notified.get();
        return count == 0L ? 0.0 : totalLatencyMicros.get() / (double) count;
    }

    public long receivedCount() {
        return received.get();
    }

    public long notifiedCount() {
        return notified.get();
    }

    public long discardedCount() {
        return discarded.get();
    }

    public long framesSent() {
        return framesSent.get();
    }

    public String statusJson() {
        StringBuilder json = new StringBuilder(256);
        json.append("{\"received\":").append(received.get())
                .append(",\"notified\":").append(notified.get())
                .append(",\"discarded\":").append(discarded.get())
                .append(",\"framesSent\":").append(framesSent.get())
                .append(",\"encodeErrors\":").append(encodeErrors.get())
                .append(",\"lastLatencyMicros\":").append(lastLatencyMicros)
                .append(",\"avgLatencyMicros\":")
                .append(String.format(java.util.Locale.ROOT, "%.3f", avgLatencyMicros()))
                .append(",\"maxLatencyMicros\":").append(maxLatencyMicros.get());
        if (lastOrderId > 0L) {
            json.append(",\"lastSlot\":").append(lastSlot)
                    .append(",\"lastPosition\":").append(lastPosition)
                    .append(",\"lastOrderId\":").append(lastOrderId)
                    .append(",\"lastUserId\":").append(lastUserId);
        }
        json.append('}');
        return json.toString();
    }
}
