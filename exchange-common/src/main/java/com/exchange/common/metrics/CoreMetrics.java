package com.exchange.common.metrics;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Minimal core-chain metrics (no Spring/Micrometer) exposed in Prometheus text format by
 * bootstrap services. Counters are process-local; gauges are last-write-wins.
 */
public final class CoreMetrics {

    private static final AtomicLong GATEWAY_REQUESTS = new AtomicLong();
    private static final AtomicLong GATEWAY_REJECTS = new AtomicLong();
    private static final AtomicLong ORDERS_SUBMITTED = new AtomicLong();
    private static final AtomicLong MATCHING_TRADES = new AtomicLong();
    private static final AtomicLong ACCOUNT_SETTLEMENTS = new AtomicLong();
    private static final AtomicLong SHADOW_LAG = new AtomicLong();
    private static final AtomicLong SHADOW_MISMATCHES = new AtomicLong();

    private CoreMetrics() {
    }

    public static void gatewayRequest() {
        GATEWAY_REQUESTS.incrementAndGet();
    }

    public static void gatewayReject() {
        GATEWAY_REJECTS.incrementAndGet();
    }

    public static void orderSubmitted() {
        ORDERS_SUBMITTED.incrementAndGet();
    }

    public static void matchingTrade() {
        MATCHING_TRADES.incrementAndGet();
    }

    public static void accountSettlement() {
        ACCOUNT_SETTLEMENTS.incrementAndGet();
    }

    public static void shadowLag(long lag) {
        SHADOW_LAG.set(Math.max(0L, lag));
    }

    public static void shadowMismatch() {
        SHADOW_MISMATCHES.incrementAndGet();
    }

    public static String prometheusText() {
        StringBuilder builder = new StringBuilder(512);
        counter(builder, "gateway_requests_total", "Gateway requests received", GATEWAY_REQUESTS.get());
        counter(builder, "gateway_rejects_total", "Gateway rejected requests", GATEWAY_REJECTS.get());
        counter(builder, "order_submitted_total", "Orders submitted to order service", ORDERS_SUBMITTED.get());
        counter(builder, "matching_trades_total", "Trades produced by matching", MATCHING_TRADES.get());
        counter(builder, "account_settlements_total",
                "Account settlement entries applied (one per account per trade)", ACCOUNT_SETTLEMENTS.get());
        gauge(builder, "shadow_lag_events", "Shadow applied-sequence lag", SHADOW_LAG.get());
        counter(builder, "shadow_mismatch_total", "Shadow state hash mismatches", SHADOW_MISMATCHES.get());
        return builder.toString();
    }

    private static void counter(StringBuilder builder, String name, String help, long value) {
        builder.append("# HELP ").append(name).append(' ').append(help).append('\n');
        builder.append("# TYPE ").append(name).append(" counter\n");
        builder.append(name).append(' ').append(value).append('\n');
    }

    private static void gauge(StringBuilder builder, String name, String help, long value) {
        builder.append("# HELP ").append(name).append(' ').append(help).append('\n');
        builder.append("# TYPE ").append(name).append(" gauge\n");
        builder.append(name).append(' ').append(value).append('\n');
    }

    public static long gatewayRequests() {
        return GATEWAY_REQUESTS.get();
    }

    public static long gatewayRejects() {
        return GATEWAY_REJECTS.get();
    }

    public static long ordersSubmitted() {
        return ORDERS_SUBMITTED.get();
    }

    public static long matchingTrades() {
        return MATCHING_TRADES.get();
    }

    public static long accountSettlements() {
        return ACCOUNT_SETTLEMENTS.get();
    }

    public static long shadowLagEvents() {
        return SHADOW_LAG.get();
    }

    public static long shadowMismatches() {
        return SHADOW_MISMATCHES.get();
    }

    /** Test helper only. */
    public static void resetForTests() {
        GATEWAY_REQUESTS.set(0L);
        GATEWAY_REJECTS.set(0L);
        ORDERS_SUBMITTED.set(0L);
        MATCHING_TRADES.set(0L);
        ACCOUNT_SETTLEMENTS.set(0L);
        SHADOW_LAG.set(0L);
        SHADOW_MISMATCHES.set(0L);
    }
}
