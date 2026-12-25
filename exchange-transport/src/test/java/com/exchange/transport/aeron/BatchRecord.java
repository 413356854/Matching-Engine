package com.exchange.transport.aeron;

import com.exchange.common.api.OrderRequest;
import java.util.List;

/**
 * 批量下单包：一次承载多条下单记录，供 Aeron 队列按“一个批次包一条消息”的方式发送。
 *
 * <p>本类型目前仅用于 {@link AeronQueueThroughputBenchmark} 的独立吞吐量测试；
 * 测试中每个 {@code BatchRecord} 固定包装 1,000 条 {@link OrderRequest}。</p>
 */
public record BatchRecord(List<OrderRequest> orders) {

    public BatchRecord {
        if (orders == null) {
            throw new IllegalArgumentException("orders must not be null");
        }
        orders = List.copyOf(orders);
    }
}
