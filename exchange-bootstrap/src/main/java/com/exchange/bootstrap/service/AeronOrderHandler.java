package com.exchange.bootstrap.service;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderQueryCodec;
import com.exchange.common.rpc.OrderResultBatchCodec;
import com.exchange.common.rpc.OrderRpcCodec;
import com.exchange.common.routing.SlotRouter;
import com.exchange.common.trace.Trace;
import com.exchange.common.trace.TraceScope;
import com.exchange.gateway.order.GatewayOrderHandler;
import com.exchange.transport.aeron.AeronIdleStrategies;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.transport.aeron.OrderQueryClient;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * Gateway 侧的 Aeron 路由（非阻塞受理）。
 *
 * <p>{@link #submit} / {@link #cancel} 把 {@code NEW_ORDER(correlationId)} / {@code CANCEL}
 * 编码后 offer 到 Order Submit WAL 队列 {@code 3000}；offer 成功后立即返回“已受理”的
 * {@link OrderResult}，不会等待 Order Slot 的结果，也不持有 future/pending 等待表。</p>
 *
 * <p>Order Slot 的结果流 {@code 1100+slot} 仍由 {@code gateway-order-results} 线程持续消费，
 * 防止结果发布端因无人订阅而回压。结果流使用 {@link OrderResultBatchCodec} 批次信封承载
 * 冻结回执后的“下单成功/失败”受理结果（一个批次内按序含多个
 * {@code OrderRpcCodec.encodeResultFrame} 帧），当前线程负责重组并解码校验，不携带撮合后的
 * 成交明细；后续订单状态回推将在这里接入。</p>
 *
 * <p>受理结果的 {@code accepted=true} 只表示请求成功进入 Aeron 队列，不代表订单已撮合/成交；
 * Gateway 对此只回 OrderAccepted/OrderRejected，不再立即发送 Trade/OrderUpdate。</p>
 *
 * <p>此路径不再等待订单结果；但 Aeron {@code offer} 在发布端背压时仍会在配置的
 * {@code rpc.timeout-ms} 内重试，入队失败返回 {@code QUEUE_FULL}。</p>
 */
public final class AeronOrderHandler implements GatewayOrderHandler, AutoCloseable {

    private static final Logger LOG = System.getLogger(AeronOrderHandler.class.getName());
    private static final int RESULT_DRAIN_FRAGMENTS = 256;
    private static final int INITIAL_ENCODE_BUFFER_BYTES = 256;

    private final Publication orderSubmitWalPublication;
    private final Subscription[] resultSubscriptions;
    private final AtomicLong correlation =
            new AtomicLong(ThreadLocalRandom.current().nextLong(1L << 32, 1L << 62));
    /** 系统内部订单号序列：请求端传入的 orderId 一律忽略，由 Gateway 按序分配。 */
    private final AtomicLong orderIdSequence = new AtomicLong();
    /** 每请求线程复用的编码缓冲（submit/cancel 编码后立即 offer；Aeron offer 同步拷贝后可覆盖）。 */
    private final ThreadLocal<byte[]> encodeBuffers =
            ThreadLocal.withInitial(() -> new byte[INITIAL_ENCODE_BUFFER_BYTES]);
    private final int slotCount;
    private final long timeoutNanos;
    private final Thread dispatcher;
    private volatile boolean running = true;
    private final Aeron ownedAeron;
    private final OrderQueryClient queryClient;

    private AeronOrderHandler(
            Publication orderSubmitWalPublication,
            Subscription[] resultSubscriptions,
            int slotCount,
            long timeoutMillis,
            Aeron ownedAeron,
            OrderQueryClient queryClient) {
        this.orderSubmitWalPublication = orderSubmitWalPublication;
        this.resultSubscriptions = resultSubscriptions;
        this.slotCount = slotCount;
        this.timeoutNanos = Math.max(1L, timeoutMillis) * 1_000_000L;
        this.dispatcher = new Thread(this::pollLoop, "gateway-order-results");
        this.dispatcher.setDaemon(true);
        this.ownedAeron = ownedAeron;
        this.queryClient = queryClient;
    }

    /** 在共享 {@link Aeron} 上建立 Order Submit WAL 发布与每个 Order Slot 的结果订阅。 */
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
        return open(aeron, settings, timeoutMillis, queryStream, replyStream, null);
    }

    private static AeronOrderHandler open(
            Aeron aeron,
            AeronSettings settings,
            long timeoutMillis,
            int queryStream,
            int replyStream,
            Aeron ownedAeron) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        int slotCount = settings.orderSlotCount();
        Publication orderSubmitWalPublication = null;
        Subscription[] resultSubscriptions = new Subscription[slotCount];
        OrderQueryClient queryClient = null;
        try {
            orderSubmitWalPublication = aeron.addPublication(
                    settings.channel(), settings.orderSubmitWalStream());
            for (int slot = 0; slot < slotCount; slot++) {
                resultSubscriptions[slot] = aeron.addSubscription(
                        settings.channel(), settings.orderReplyStream(slot));
            }
            queryClient = OrderQueryClient.open(
                    aeron, settings.channel(), queryStream, replyStream, timeoutMillis);
        } catch (RuntimeException e) {
            if (queryClient != null) {
                queryClient.close();
            }
            closeAll(new Object[] {orderSubmitWalPublication});
            closeAll(resultSubscriptions);
            throw e;
        }
        AeronOrderHandler handler = new AeronOrderHandler(
                orderSubmitWalPublication, resultSubscriptions, slotCount, timeoutMillis,
                ownedAeron, queryClient);
        handler.dispatcher.start();
        return handler;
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
            return open(aeron, settings, timeoutMillis, queryStream, replyStream, aeron);
        } catch (RuntimeException e) {
            aeron.close();
            throw e;
        }
    }

    @Override
    public OrderResult submit(OrderRequest request) {
        try (TraceScope ignored = Trace.rootSampled("order.gateway.submit")) {
            OrderRequest assigned = assignOrderId(request);
            int slot = SlotRouter.orderSlot(assigned.symbolId(), slotCount);
            long correlationId = correlation.incrementAndGet();
            byte[] buffer = encodeBuffer(OrderIngressCodec.newOrderLength(assigned));
            int length;
            try (TraceScope ignoredEncode = Trace.open("order.gateway.encode")) {
                length = OrderIngressCodec.encodeNewOrderInto(correlationId, assigned, buffer);
            }
            boolean sent;
            try (TraceScope ignoredOffer = Trace.open("order.gateway.offer")) {
                sent = offer(orderSubmitWalPublication, buffer, length);
            }
            if (!sent) {
                LOG.log(Level.WARNING, "order {0} send failed: slot={1}", "submit", slot);
                return rejected(assigned.orderId(), assigned.userId(), assigned.symbolId());
            }
            return accepted(assigned);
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

    /** 请求端的 orderId 不生效，系统按单调递增序列号直接作为 orderId。 */
    private OrderRequest assignOrderId(OrderRequest request) {
        return new OrderRequest(
                orderIdSequence.incrementAndGet(),
                request.userId(),
                request.symbolId(),
                request.side(),
                request.orderType(),
                request.price(),
                request.quantity(),
                request.clientOrderId(),
                request.timestamp(),
                request.amount());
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
        return new OrderResult(
                true, RejectReason.NONE.code(), request.orderId(), request.userId(),
                request.symbolId(), request.side(), request.price(), request.quantity(),
                0L, request.quantity(), OrderStatus.NEW.code(), List.of());
    }

    private static OrderResult acceptedCancel(long orderId, long userId, int symbolId) {
        // 仅表示撤单请求已受理入队；真实撤单结果由后续状态回推链路发送。
        return new OrderResult(
                true, RejectReason.NONE.code(), orderId, userId, symbolId, (byte) 0,
                0L, 0L, 0L, 0L, OrderStatus.NEW.code(), List.of());
    }

    private void pollLoop() {
        IdleStrategy idle = AeronIdleStrategies.create();
        FragmentHandler drain = (buffer, offset, length, header) -> {
            if (length <= 0) {
                return;
            }
            byte[] payload = new byte[length];
            buffer.getBytes(offset, payload);
            if (!OrderResultBatchCodec.isBatch(payload)) {
                // 滚动升级期间旧 Order Slot 仍可能发单条结果帧；无消费者阶段只排空。
                return;
            }
            // 当前只消费结果流，避免 Order Slot 的结果发布端回压；按批次解出逐条结果帧，
            // 后续订单状态回推在此用 correlationId/OrderResult 路由给客户端。
            for (byte[] frame : OrderResultBatchCodec.decode(payload)) {
                OrderRpcCodec.decodeResultFrame(frame);
            }
        };
        // FragmentAssembler 内部保存每个订阅的分片重组状态，不能在多个 Slot 的流之间复用。
        FragmentAssembler[] assemblers = new FragmentAssembler[resultSubscriptions.length];
        for (int slot = 0; slot < assemblers.length; slot++) {
            assemblers[slot] = new FragmentAssembler(drain);
        }
        while (running) {
            int fragments = 0;
            for (int slot = 0; slot < resultSubscriptions.length; slot++) {
                fragments += resultSubscriptions[slot].poll(
                        assemblers[slot], RESULT_DRAIN_FRAGMENTS);
            }
            idle.idle(fragments);
        }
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

    private static void closeAll(Object[] resources) {
        for (Object resource : resources) {
            if (resource == null) {
                continue;
            }
            try {
                if (resource instanceof Subscription subscription) {
                    subscription.close();
                } else if (resource instanceof Publication publication) {
                    publication.close();
                }
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
    }

    @Override
    public void close() {
        running = false;
        try {
            dispatcher.join(2_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (queryClient != null) {
            queryClient.close();
        }
        closeAll(resultSubscriptions);
        closeAll(new Object[] {orderSubmitWalPublication});
        if (ownedAeron != null) {
            ownedAeron.close();
        }
    }
}
