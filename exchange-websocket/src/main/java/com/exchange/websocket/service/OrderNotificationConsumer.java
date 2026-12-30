package com.exchange.websocket.service;

import com.exchange.common.notify.OrderNotificationRecord;
import com.exchange.common.rpc.OrderNotificationBatchCodec;
import com.exchange.transport.aeron.AeronIdleStrategies;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongPredicate;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;

/**
 * websocket 模块的委托通知队列消费者：订阅 {@code order-notify-aeron}（默认 Stream 1950），
 * 直接按大端字节序从 Aeron {@link DirectBuffer} 解码 {@link OrderNotificationBatchCodec}
 * 批次并逐条交给处理器（默认按 userId 推送给已订阅用户，无订阅用户直接丢弃）。
 *
 * <p>单消费者线程轮询订阅，使用 {@link FragmentAssembler} 兼容分片；非法消息只计数并记录日志，
 * 不中断消费线程。可选 {@code userIdFilter} 在构造记录对象前按 userId 过滤，未订阅用户的
 * 通知只读取 orderId/userId 后跳过，不分配 {@link OrderNotificationRecord}、不进入处理器。
 * 发布端为 best-effort 非阻塞投递，消费变慢不会阻塞 Order update 主链路。</p>
 */
public final class OrderNotificationConsumer implements AutoCloseable {

    private static final Logger LOG =
            System.getLogger(OrderNotificationConsumer.class.getName());
    private static final int POLL_FRAGMENTS = 256;
    private static final ByteOrder WIRE_ORDER = ByteOrder.BIG_ENDIAN;
    private static final int FIXED_RECORD_LENGTH =
            OrderNotificationBatchCodec.FIXED_RECORD_LENGTH;
    private static final int MIN_RECORD_LENGTH = OrderNotificationBatchCodec.MIN_RECORD_LENGTH;
    private static final int MAX_CLIENT_ORDER_ID_BYTES =
            OrderNotificationBatchCodec.MAX_CLIENT_ORDER_ID_BYTES;
    private static final int HEADER_LENGTH = OrderNotificationBatchCodec.HEADER_LENGTH;
    // record 固定部分布局（大端）：orderId:8 | userId:8 | symbolId:4 | status:1 | rejectReason:1 |
    //                    quantity:8 | filledQuantity:8 | filledAmount:8 |
    //                    submittedAtMicros:8 | submittedAtNanos:8 | updatedAtMicros:8
    // 固定部分之后是变长 clientOrderId：uint16 长度 + UTF-8 字节（v4）。
    private static final int OFF_USER_ID = 8;
    private static final int OFF_SYMBOL_ID = 16;
    private static final int OFF_STATUS = 20;
    private static final int OFF_REJECT_REASON = 21;
    private static final int OFF_QUANTITY = 22;
    private static final int OFF_FILLED_QUANTITY = 30;
    private static final int OFF_FILLED_AMOUNT = 38;
    private static final int OFF_SUBMITTED_AT_MICROS = 46;
    private static final int OFF_SUBMITTED_AT_NANOS = 54;
    private static final int OFF_UPDATED_AT_MICROS = 62;

    /** 单条委托通知处理器。 */
    @FunctionalInterface
    public interface Handler {
        void onNotification(int slot, long position, OrderNotificationRecord record);
    }

    private final int streamId;
    private final Subscription subscription;
    private final FragmentAssembler assembler;
    private final Handler handler;
    private final LongPredicate userIdFilter;
    private final Thread thread;
    private final AtomicLong batches = new AtomicLong();
    private final AtomicLong notifications = new AtomicLong();
    private final AtomicLong filtered = new AtomicLong();
    private final AtomicLong decodeErrors = new AtomicLong();
    private final AtomicLong handlerErrors = new AtomicLong();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile boolean running = true;
    private volatile int lastSlot = -1;
    private volatile long lastPosition = -1L;
    private volatile long lastOrderId = -1L;
    private volatile long lastUserId = -1L;
    private volatile long lastUpdatedAtMicros;

    public OrderNotificationConsumer(
            Aeron aeron, String channel, int streamId, Handler handler) {
        this(aeron, channel, streamId, handler, null);
    }

    public OrderNotificationConsumer(
            Aeron aeron, String channel, int streamId, Handler handler,
            LongPredicate userIdFilter) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (channel == null || channel.isBlank()) {
            throw new IllegalArgumentException("channel must not be blank");
        }
        if (streamId <= 0) {
            throw new IllegalArgumentException("streamId must be > 0: " + streamId);
        }
        this.streamId = streamId;
        this.handler = handler == null ? (slot, position, record) -> { } : handler;
        this.userIdFilter = userIdFilter;
        this.subscription = aeron.addSubscription(channel, streamId);
        this.assembler = new FragmentAssembler(
                (buffer, offset, length, header) ->
                        onMessage(buffer, offset, length, header.position()));
        this.thread = new Thread(this::run, "order-notification-consumer");
        this.thread.setDaemon(true);
    }

    public void start() {
        if (closed.get()) {
            throw new IllegalStateException("order notification consumer is closed");
        }
        if (started.compareAndSet(false, true)) {
            thread.start();
        }
    }

    private void run() {
        IdleStrategy idle = AeronIdleStrategies.create();
        while (running) {
            int fragments = 0;
            try {
                fragments = subscription.poll(assembler, POLL_FRAGMENTS);
            } catch (RuntimeException e) {
                if (running) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.ERROR, "order notification consumer poll failed", e);
                }
            }
            idle.idle(fragments);
        }
    }

    private void onMessage(DirectBuffer buffer, int offset, int length, long position) {
        if (length <= 0) {
            return;
        }
        int slot;
        int count;
        try {
            if (length < HEADER_LENGTH) {
                throw new IllegalArgumentException(
                        "order notification batch too short: " + length);
            }
            int magic = buffer.getInt(offset, WIRE_ORDER);
            int version = buffer.getShort(offset + Integer.BYTES, WIRE_ORDER);
            slot = buffer.getInt(offset + Integer.BYTES + Short.BYTES, WIRE_ORDER);
            count = buffer.getInt(
                    offset + Integer.BYTES + Short.BYTES + Integer.BYTES, WIRE_ORDER);
            OrderNotificationBatchCodec.validateHeader(magic, version, slot, count, length);
        } catch (RuntimeException e) {
            decodeErrors.incrementAndGet();
            LOG.log(Level.ERROR, "order notification consumer: invalid notification batch", e);
            return;
        }
        batches.incrementAndGet();
        lastSlot = slot;
        lastPosition = position;
        int filteredInBatch = 0;
        int index = offset + HEADER_LENGTH;
        int end = offset + length;
        LongPredicate filter = userIdFilter;
        try {
            for (int i = 0; i < count; i++) {
                if (end - index < MIN_RECORD_LENGTH) {
                    throw new IllegalArgumentException(
                            "order notification record truncated at index " + i);
                }
                long orderId = buffer.getLong(index, WIRE_ORDER);
                long userId = buffer.getLong(index + OFF_USER_ID, WIRE_ORDER);
                int clientOrderIdLength =
                        buffer.getShort(index + FIXED_RECORD_LENGTH, WIRE_ORDER) & 0xFFFF;
                if (clientOrderIdLength > MAX_CLIENT_ORDER_ID_BYTES
                        || clientOrderIdLength > end - index - MIN_RECORD_LENGTH) {
                    throw new IllegalArgumentException(
                            "invalid order notification clientOrderId length: "
                                    + clientOrderIdLength);
                }
                int recordLength = MIN_RECORD_LENGTH + clientOrderIdLength;
                if (filter != null && !filter.test(userId)) {
                    filteredInBatch++;
                    index += recordLength;
                    continue;
                }
                String clientOrderId = "";
                if (clientOrderIdLength > 0) {
                    byte[] bytes = new byte[clientOrderIdLength];
                    buffer.getBytes(index + MIN_RECORD_LENGTH, bytes);
                    clientOrderId = new String(bytes, StandardCharsets.UTF_8);
                }
                OrderNotificationRecord record = new OrderNotificationRecord(
                        orderId,
                        userId,
                        buffer.getInt(index + OFF_SYMBOL_ID, WIRE_ORDER),
                        buffer.getByte(index + OFF_STATUS),
                        buffer.getByte(index + OFF_REJECT_REASON),
                        buffer.getLong(index + OFF_QUANTITY, WIRE_ORDER),
                        buffer.getLong(index + OFF_FILLED_QUANTITY, WIRE_ORDER),
                        buffer.getLong(index + OFF_FILLED_AMOUNT, WIRE_ORDER),
                        buffer.getLong(index + OFF_SUBMITTED_AT_MICROS, WIRE_ORDER),
                        buffer.getLong(index + OFF_SUBMITTED_AT_NANOS, WIRE_ORDER),
                        buffer.getLong(index + OFF_UPDATED_AT_MICROS, WIRE_ORDER),
                        clientOrderId);
                notifications.incrementAndGet();
                lastOrderId = orderId;
                lastUserId = userId;
                lastUpdatedAtMicros = record.updatedAtMicros();
                try {
                    handler.onNotification(slot, position, record);
                } catch (RuntimeException e) {
                    handlerErrors.incrementAndGet();
                    LOG.log(Level.ERROR,
                            "order notification handler failed: slot=" + slot
                                    + " position=" + position
                                    + " orderId=" + orderId
                                    + " userId=" + userId, e);
                }
                index += recordLength;
            }
            if (index != end) {
                throw new IllegalArgumentException(
                        "order notification batch has trailing bytes: " + (end - index));
            }
        } catch (RuntimeException e) {
            decodeErrors.incrementAndGet();
            LOG.log(Level.ERROR, "order notification consumer: invalid notification batch", e);
            return;
        }
        if (filteredInBatch > 0) {
            filtered.addAndGet(filteredInBatch);
        }
    }

    public int streamId() {
        return streamId;
    }

    public long batchesReceived() {
        return batches.get();
    }

    public long notificationsReceived() {
        return notifications.get();
    }

    public long filteredCount() {
        return filtered.get();
    }

    public long decodeErrors() {
        return decodeErrors.get();
    }

    public long handlerErrors() {
        return handlerErrors.get();
    }

    /** 供 websocket 服务 HTTP 观测当前消费进度与最近一条委托通知。 */
    public String statusJson() {
        StringBuilder json = new StringBuilder(256);
        json.append("{\"stream\":").append(streamId)
                .append(",\"batches\":").append(batches.get())
                .append(",\"notifications\":").append(notifications.get())
                .append(",\"filtered\":").append(filtered.get())
                .append(",\"decodeErrors\":").append(decodeErrors.get())
                .append(",\"handlerErrors\":").append(handlerErrors.get());
        if (lastOrderId > 0L) {
            json.append(",\"lastSlot\":").append(lastSlot)
                    .append(",\"lastPosition\":").append(lastPosition)
                    .append(",\"lastOrderId\":").append(lastOrderId)
                    .append(",\"lastUserId\":").append(lastUserId)
                    .append(",\"lastUpdatedAtMicros\":").append(lastUpdatedAtMicros);
        }
        json.append('}');
        return json.toString();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        running = false;
        if (started.get()) {
            try {
                thread.join(3_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        try {
            subscription.close();
        } catch (RuntimeException ignored) {
            // best effort
        }
    }
}
