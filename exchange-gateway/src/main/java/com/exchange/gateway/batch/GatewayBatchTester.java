package com.exchange.gateway.batch;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.gateway.order.GatewayOrderHandler;
import com.exchange.gateway.order.OrderRequestPool;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Gateway 批量下单测试器：在一个方法内 for 循环调用 Gateway 正式使用的
 * {@link GatewayOrderHandler#submit(OrderRequest)}，不走 TCP/SBE 编解码，
 * 用于本地模拟多个 Gateway 同时压 Order/Account。
 *
 * <p>每次调用是一个串行循环；要模拟 Gateway 集群，可由 HTTP 层并发调用本方法
 * （默认最多 4 个并发请求），或启动多个 Gateway 进程分别调用。</p>
 *
 * <p>异步 Aeron 受理模式下，循环测得的延迟是“提交到入队受理”的延迟，
 * {@code accepted} 不代表订单已撮合/成交。</p>
 */
public final class GatewayBatchTester {

    static final int MAX_ORDERS_PER_REQUEST = 5_000_000;

    private final GatewayOrderHandler handler;
    private final AtomicLong clientOrderIdSequence = new AtomicLong();

    public GatewayBatchTester(GatewayOrderHandler handler) {
        if (handler == null) {
            throw new IllegalArgumentException("handler must not be null");
        }
        this.handler = handler;
    }

    public BatchTestResult batchTest(BatchTestRequest request) {
        return measuredBatchTest(request);
    }

    private BatchTestResult measuredBatchTest(BatchTestRequest request) {
        if (request.orders() > MAX_ORDERS_PER_REQUEST) {
            throw new IllegalArgumentException(
                    "orders must be <= " + MAX_ORDERS_PER_REQUEST);
        }
        int orders = request.orders();

        long[] latencies = new long[orders];
        Map<Byte, Long> rejectReasons = new HashMap<>();
        int accepted = 0;
        int rejected = 0;
        long trades = 0L;
        long start = System.nanoTime();
        for (int i = 0; i < orders; i++) {
            // orderId = 0 为占位：Gateway 会忽略请求端的 orderId 并由系统序列号生成。
            // 请求对象取自池；submit 完成后（offer 后）由实现方回收，循环内只使用返回结果。
            OrderRequest order = OrderRequestPool.acquire();
            order.set(
                    0L,
                    request.userId(),
                    request.symbolId(),
                    request.side(),
                    (byte) 0,
                    request.price(),
                    request.quantity(),
                    request.clientOrderIdPrefix() + clientOrderIdSequence.incrementAndGet(),
                    System.currentTimeMillis());
            long t0 = System.nanoTime();
            OrderResult result = handler.submit(order);
            latencies[i] = System.nanoTime() - t0;
            if (result.accepted()) {
                accepted++;
                trades += result.trades().size();
            } else {
                rejected++;
                rejectReasons.merge(result.reason(), 1L, Long::sum);
            }
        }
        long elapsed = System.nanoTime() - start;
        Arrays.sort(latencies);
        long sum = 0L;
        for (long latency : latencies) {
            sum += latency;
        }
        return new BatchTestResult(
                orders,
                accepted + rejected,
                accepted,
                rejected,
                trades,
                elapsed,
                percentile(latencies, 50.0),
                percentile(latencies, 99.0),
                latencies[latencies.length - 1],
                sum / orders,
                rejectReasons);
    }

    private static long percentile(long[] sorted, double percentile) {
        int index = (int) Math.ceil(percentile / 100.0 * sorted.length) - 1;
        index = Math.max(0, Math.min(sorted.length - 1, index));
        return sorted[index];
    }
}
