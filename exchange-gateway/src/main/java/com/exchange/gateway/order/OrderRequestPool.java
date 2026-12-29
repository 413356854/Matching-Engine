package com.exchange.gateway.order;

import com.exchange.common.api.OrderRequest;
import org.agrona.concurrent.ManyToManyConcurrentArrayQueue;

/**
 * Gateway 侧 {@link OrderRequest} 对象池（全进程共享，无锁 MPMC 环形队列，offer/poll 不分配节点）。
 *
 * <p>启动时预分配 {@value #INITIAL_POOL_SIZE} 个实例（按 2 的幂向上取整容量 16,384）；
 * {@link #acquire()} 池空时回退为新建实例（不阻塞），{@link #release(OrderRequest)} 池满时
 * 直接丢弃。约定：由 Gateway 入口（{@code GatewayHandler} / {@code GatewayBatchTester}）
 * {@code acquire} 并填充字段，{@code AeronOrderHandler.submit} 在编码 + offer 完成
 * （含失败/异常路径）后 {@code release} 归还；调用方不得在 {@code submit} 返回后继续
 * 持有/读取该实例。</p>
 */
public final class OrderRequestPool {

    /** 预分配池大小（用户口径：先池化 1w）。 */
    public static final int INITIAL_POOL_SIZE = 10_000;

    private static final OrderRequestPool SHARED = new OrderRequestPool(INITIAL_POOL_SIZE);

    private final ManyToManyConcurrentArrayQueue<OrderRequest> pool;

    OrderRequestPool(int initialSize) {
        if (initialSize <= 0) {
            throw new IllegalArgumentException("initialSize must be > 0: " + initialSize);
        }
        this.pool = new ManyToManyConcurrentArrayQueue<>(initialSize);
        for (int i = 0; i < initialSize; i++) {
            pool.offer(new OrderRequest());
        }
    }

    /** 从共享池取用一个请求实例（池空时新建独立实例，调用方仍须先 {@code set} 全字段）。 */
    public static OrderRequest acquire() {
        return SHARED.pollOrNew();
    }

    /** 把请求实例归还共享池（池满则丢弃；null 忽略）。 */
    public static void release(OrderRequest request) {
        if (request != null) {
            SHARED.offerIfRoom(request);
        }
    }

    OrderRequest pollOrNew() {
        OrderRequest request = pool.poll();
        return request != null ? request : new OrderRequest();
    }

    boolean offerIfRoom(OrderRequest request) {
        return request != null && pool.offer(request);
    }
}
