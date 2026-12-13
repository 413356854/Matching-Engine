package com.exchange.common.metrics;

/** JMX view of the core-chain counters (accessible via jconsole / JMX Exporter). */
public interface CoreMetricsJmxMBean {

    long getGatewayRequests();

    long getGatewayRejects();

    long getOrdersSubmitted();

    long getMatchingTrades();

    long getAccountSettlements();

    long getShadowLagEvents();

    long getShadowMismatches();
}