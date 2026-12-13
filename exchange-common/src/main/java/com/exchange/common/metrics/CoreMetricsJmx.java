package com.exchange.common.metrics;

/** JMX MBean implementation delegating to {@link CoreMetrics}. */
public final class CoreMetricsJmx implements CoreMetricsJmxMBean {

    @Override
    public long getGatewayRequests() {
        return CoreMetrics.gatewayRequests();
    }

    @Override
    public long getGatewayRejects() {
        return CoreMetrics.gatewayRejects();
    }

    @Override
    public long getOrdersSubmitted() {
        return CoreMetrics.ordersSubmitted();
    }

    @Override
    public long getMatchingTrades() {
        return CoreMetrics.matchingTrades();
    }

    @Override
    public long getAccountSettlements() {
        return CoreMetrics.accountSettlements();
    }

    @Override
    public long getShadowLagEvents() {
        return CoreMetrics.shadowLagEvents();
    }

    @Override
    public long getShadowMismatches() {
        return CoreMetrics.shadowMismatches();
    }
}