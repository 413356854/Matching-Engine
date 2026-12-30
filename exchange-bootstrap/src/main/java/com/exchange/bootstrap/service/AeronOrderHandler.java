package com.exchange.bootstrap.service;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderQueryCodec;
import com.exchange.common.routing.SlotRouter;
import com.exchange.common.trace.Trace;
import com.exchange.common.trace.TraceScope;
import com.exchange.gateway.order.GatewayOrderHandler;
import com.exchange.gateway.order.OrderRequestPool;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.transport.aeron.OrderQueryClient;
import io.aeron.Aeron;
import io.aeron.Publication;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * Gateway 侧的 Aeron 路由（非阻塞受理）。
 *
 * <p>{@link #submit} / {@link #cancel} 把 {@code NEW_ORDER(correlationId)} / {@code CANCEL}
 * 编码后 offer 到 Order Submit WAL 队列 {@code 3000}；offer 成功后立即返回“已受理”的
 * {@link OrderResult}，不会等待 Order Slot 的结果，也不持有 future/pending 等待表。</p>
 *
 * <p>Gateway 的同步响应只表示“委托请求已入队受理”（委托成功），不代表订单已撮合/成交；
 * 订单生效、成交、撤单、拒绝等状态变更统一由 Order 的委托通知队列（{@code order-notify-aeron}，
 * Stream 1950）经 WebSocket 推送给用户，不再产出/消费 Gateway 结果流。</p>
 *
 * <p>受理结果的 {@code accepted=true} 只表示请求成功进入 Aeron 队列，不代表订单已撮合/成交；
 * Gateway 对此只回 OrderAccepted/OrderRejected，不再立即发送 Trade/OrderUpdate。</p>
 *
 * <p><b>orderId 分配：</b>Gateway 不再生成系统订单号，请求里的 orderId 一律清零占位；
 * 系统 orderId 由 WAL（{@code wal-order-consumer}）在写盘/分发前随 WAL 序列自增分配，
 * 用户可通过同步 OrderAccepted 帧里的 {@code clientOrderId}（原样回传）和后续委托通知
 * （同时携带 orderId 与 clientOrderId）对标订单。因此受理结果里的 {@code orderId} 固定为 0。</p>
 *
 * <p>此路径不再等待订单结果；但 Aeron {@code offer} 在发布端背压时仍会在配置的
 * {@code rpc.timeout-ms} 内重试，入队失败返回 {@code QUEUE_FULL}。</p>
 */
public final class AeronOrderHandler implements GatewayOrderHandler, AutoCloseable {

    private static final Logger LOG = System.getLogger(AeronOrderHandler.class.getName());
    private static final int INITIAL_ENCODE_BUFFER_BYTES = 256;
    /**
     * order-submit-wal 单条流的 IPC term 长度。全局 driver 默认 8m（发布窗口 4 MiB），
     * 该流通过 channel 参数单独覆盖为 16m：发布窗口 8 MiB（约 65,536 笔 128B 订单帧）。
     */
    public static final String DEFAULT_ORDER_SUBMIT_WAL_TERM_LENGTH = "16m";

    private final Publication orderSubmitWalPublication;
    private final AtomicLong correlation =
            new AtomicLong(ThreadLocalRandom.current().nextLong(1L << 32, 1L << 62));
    /** 每请求线程复用的编码缓冲（submit/cancel 编码后立即 offer；Aeron offer 同步拷贝后可覆盖）。 */
    private final ThreadLocal<byte[]> encodeBuffers =
            ThreadLocal.withInitial(() -> new byte[INITIAL_ENCODE_BUFFER_BYTES]);
    private final int slotCount;
    private final long timeoutNanos;
    private volatile boolean running = true;
    private final Aeron ownedAeron;
    private final OrderQueryClient queryClient;

    private AeronOrderHandler(
            Publication orderSubmitWalPublication,
            int slotCount,
            long timeoutMillis,
            Aeron ownedAeron,
            OrderQueryClient queryClient) {
        this.orderSubmitWalPublication = orderSubmitWalPublication;
        this.slotCount = slotCount;
        this.timeoutNanos = Math.max(1L, timeoutMillis) * 1_000_000L;
        this.ownedAeron = ownedAeron;
        this.queryClient = queryClient;
    }

    /** 在共享 {@link Aeron} 上建立 Order Submit WAL 发布与委托查询客户端。 */
    public static AeronOrderHandler open(Aeron aeron, AeronSettings settings, long timeoutMillis) {
        return open(aeron, settings, timeoutMillis,
                OrderQueryCodec.DEFAULT_QUERY_STREAM, OrderQueryCodec.DEFAULT_REPLY_STREAM);
    }

    /** 同上，并指定 Order 实时委托查询流/应答流 Stream ID。 */
    public static AeronOrderHandler open(
            Aeron aeron,
            AeronSettings settings,
            long timeoutMillis,
            int queryStream,
            int replyStream) {
        return open(aeron, settings, timeoutMillis, queryStream, replyStream,
                DEFAULT_ORDER_SUBMIT_WAL_TERM_LENGTH, null);
    }

    /** 同上，并覆盖 order-submit-wal 单条流的 IPC term 长度（如 "16m" 使发布窗口翻倍到 8 MiB）。 */
    public static AeronOrderHandler open(
            Aeron aeron,
            AeronSettings settings,
            long timeoutMillis,
            int queryStream,
            int replyStream,
            String orderSubmitWalTermLength) {
        return open(aeron, settings, timeoutMillis, queryStream, replyStream,
                orderSubmitWalTermLength, null);
    }

    private static AeronOrderHandler open(
            Aeron aeron,
            AeronSettings settings,
            long timeoutMillis,
            int queryStream,
            int replyStream,
            String orderSubmitWalTermLength,
            Aeron ownedAeron) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        int slotCount = settings.orderSlotCount();
        Publication orderSubmitWalPublication = null;
        OrderQueryClient queryClient = null;
        try {
            orderSubmitWalPublication = aeron.addPublication(
                    orderSubmitWalChannel(settings.channel(), orderSubmitWalTermLength),
                    settings.orderSubmitWalStream());
            queryClient = OrderQueryClient.open(
                    aeron, settings.channel(), queryStream, replyStream, timeoutMillis);
        } catch (RuntimeException e) {
            if (queryClient != null) {
                queryClient.close();
            }
            closeQuietly(orderSubmitWalPublication);
            throw e;
        }
        return new AeronOrderHandler(
                orderSubmitWalPublication, slotCount, timeoutMillis, ownedAeron, queryClient);
    }

    /**
     * 把 term-length 参数附加/替换到 Aeron channel URI 上。只作用于 order-submit-wal
     * publication；其他流和订阅端仍使用全局 aeron:ipc（订阅端按 streamId 连接，不受该参数影响）。
     */
    static String orderSubmitWalChannel(String channel, String termLength) {
        String value = termLength == null ? "" : termLength.trim();
        if (value.isEmpty()) {
            return channel;
        }
        String param = "term-length=" + value;
        int queryStart = channel.indexOf('?');
        if (queryStart < 0) {
            return channel + "?" + param;
        }
        String prefix = channel.substring(0, queryStart);
        String[] parts = channel.substring(queryStart + 1).split("&");
        StringBuilder result = new StringBuilder(prefix).append('?');
        boolean first = true;
        boolean replaced = false;
        for (String part : parts) {
            if (part.isEmpty()) {
                continue;
            }
            if (part.startsWith("term-length=")) {
                if (replaced) {
                    continue;
                }
                part = param;
                replaced = true;
            }
            if (!first) {
                result.append('&');
            }
            result.append(part);
            first = false;
        }
        if (!replaced) {
            if (!first) {
                result.append('&');
            }
            result.append(param);
        }
        return result.toString();
    }

    /** 自建 Aeron 的便捷版本（Gateway 进程独立部署时使用）。 */
    public static AeronOrderHandler open(AeronSettings settings, long timeoutMillis) {
        return open(settings, timeoutMillis,
                OrderQueryCodec.DEFAULT_QUERY_STREAM, OrderQueryCodec.DEFAULT_REPLY_STREAM);
    }

    public static AeronOrderHandler open(
            AeronSettings settings, long timeoutMillis, int queryStream, int replyStream) {
        Aeron aeron = AeronSupport.connect(settings.aeronDir());
        try {
            return open(aeron, settings, timeoutMillis, queryStream, replyStream,
                    DEFAULT_ORDER_SUBMIT_WAL_TERM_LENGTH, aeron);
        } catch (RuntimeException e) {
            aeron.close();
            throw e;
        }
    }

    int orderSubmitWalTermBufferLength() {
        return orderSubmitWalPublication.termBufferLength();
    }

    @Override
    public OrderResult submit(OrderRequest request) {
        try {
            try (TraceScope ignored = Trace.rootSampled("order.gateway.submit")) {
                // orderId 不再由 Gateway 生成：清零占位，由 WAL 随序列号自增赋号并持久化。
                request.setOrderId(0L);
                int slot = SlotRouter.orderSlot(request.symbolId(), slotCount);
                long correlationId = correlation.incrementAndGet();
                byte[] buffer = encodeBuffer(OrderIngressCodec.newOrderLength(request));
                int length;
                try (TraceScope ignoredEncode = Trace.open("order.gateway.encode")) {
                    length = OrderIngressCodec.encodeNewOrderInto(correlationId, request, buffer);
                }
                boolean sent;
                try (TraceScope ignoredOffer = Trace.open("order.gateway.offer")) {
                    sent = offer(orderSubmitWalPublication, buffer, length);
                }
                if (!sent) {
                    LOG.log(Level.WARNING, "order {0} send failed: slot={1}", "submit", slot);
                    return rejected(request.orderId(), request.userId(), request.symbolId());
                }
                return accepted(request);
            }
        } finally {
            // 编码 + offer 已完成（含失败/异常路径）：请求对象归还池；调用方不得在 submit 返回后继续读取。
            OrderRequestPool.release(request);
        }
    }

    private byte[] encodeBuffer(int required) {
        byte[] buffer = encodeBuffers.get();
        if (buffer.length < required) {
            buffer = new byte[required];
            encodeBuffers.set(buffer);
        }
        return buffer;
    }

    @Override
    public OrderResult cancel(long orderId, long userId, int symbolId) {
        try (TraceScope ignored = Trace.rootSampled("order.gateway.cancel")) {
            int slot = SlotRouter.orderSlot(symbolId, slotCount);
            long correlationId = correlation.incrementAndGet();
            byte[] buffer = encodeBuffer(OrderIngressCodec.CANCEL_LENGTH);
            int length;
            try (TraceScope ignoredEncode = Trace.open("order.gateway.encode")) {
                length = OrderIngressCodec.encodeCancelInto(
                        correlationId, orderId, userId, symbolId, buffer);
            }
            boolean sent;
            try (TraceScope ignoredOffer = Trace.open("order.gateway.offer")) {
                sent = offer(orderSubmitWalPublication, buffer, length);
            }
            if (!sent) {
                LOG.log(Level.WARNING, "order {0} send failed: slot={1}", "cancel", slot);
                return rejected(orderId, userId, symbolId);
            }
            return acceptedCancel(orderId, userId, symbolId);
        }
    }

    @Override
    public OrderQueryResult query(OrderQueryRequest request) {
        return queryClient.queryUser(request);
    }

    private static OrderResult accepted(OrderRequest request) {
        // orderId 固定 0 占位：真实系统订单号由 WAL 分配，后续经委托通知返回。
        return new OrderResult(
                true, RejectReason.NONE.code(), 0L, request.userId(),
                request.symbolId(), request.side(), request.price(), request.quantity(),
                0L, request.quantity(), OrderStatus.NEW.code(), List.of());
    }

    private static OrderResult acceptedCancel(long orderId, long userId, int symbolId) {
        // 仅表示撤单请求已受理入队；真实撤单结果由后续状态回推链路发送。
        return new OrderResult(
                true, RejectReason.NONE.code(), orderId, userId, symbolId, (byte) 0,
                0L, 0L, 0L, 0L, OrderStatus.NEW.code(), List.of());
    }

    private boolean offer(Publication publication, byte[] payload, int length) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        long deadline = System.nanoTime() + timeoutNanos;
        while (running) {
            long result;
            try (TraceScope ignored = Trace.open("order.gateway.offer.attempt")) {
                result = publication.offer(buffer, 0, length);
            }
            if (result >= 0L) {
                return true;
            }
            if (result == Publication.CLOSED) {
                return false;
            }
            if (System.nanoTime() > deadline) {
                return false;
            }
            try (TraceScope ignored = Trace.open("order.gateway.offer.wait")) {
                LockSupport.parkNanos(200L);
            }
        }
        return false;
    }

    private static OrderResult rejected(long orderId, long userId, int symbolId) {
        return new OrderResult(
                false, RejectReason.QUEUE_FULL.code(), orderId, userId, symbolId,
                (byte) 0, 0L, 0L, 0L, 0L, (byte) 4, List.of());
    }

    public int slotCount() {
        return slotCount;
    }

    private static void closeQuietly(Publication publication) {
        if (publication == null) {
            return;
        }
        try {
            publication.close();
        } catch (RuntimeException ignored) {
            // best effort
        }
    }

    @Override
    public void close() {
        running = false;
        if (queryClient != null) {
            queryClient.close();
        }
        closeQuietly(orderSubmitWalPublication);
        if (ownedAeron != null) {
            ownedAeron.close();
        }
    }
}
