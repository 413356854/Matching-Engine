package com.exchange.gateway.batch;

import java.util.Map;

/**
 * Gateway 批量下单测试结果；拒绝原因按 wire code 聚合。
 *
 * <p>请求端走异步 Aeron 受理时，{@code accepted} 只表示已入队受理，{@code trades} 为 0；
 * 真实成交/订单状态由后续状态推送链路发送。</p>
 */
public record BatchTestResult(
        int requested,
        int submitted,
        int accepted,
        int rejected,
        long trades,
        long elapsedNanos,
        long p50Nanos,
        long p99Nanos,
        long maxNanos,
        long meanNanos,
        Map<Byte, Long> rejectReasons) {

    public BatchTestResult {
        rejectReasons = Map.copyOf(rejectReasons == null ? Map.of() : rejectReasons);
    }

    public double elapsedMs() {
        return elapsedNanos / 1_000_000.0;
    }

    public double p50Ms() {
        return p50Nanos / 1_000_000.0;
    }

    public double p99Ms() {
        return p99Nanos / 1_000_000.0;
    }

    public double maxMs() {
        return maxNanos / 1_000_000.0;
    }

    public double meanMs() {
        return meanNanos / 1_000_000.0;
    }
}
