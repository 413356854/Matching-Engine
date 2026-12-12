package com.exchange.common.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CoreMetricsTest {

    @BeforeEach
    void reset() {
        CoreMetrics.resetForTests();
    }

    @Test
    void exposesPrometheusCountersAndGauge() {
        CoreMetrics.gatewayRequest();
        CoreMetrics.gatewayReject();
        CoreMetrics.orderSubmitted();
        CoreMetrics.matchingTrade();
        CoreMetrics.accountSettlement();
        CoreMetrics.shadowLag(7L);
        CoreMetrics.shadowMismatch();

        String text = CoreMetrics.prometheusText();
        assertThat(text).contains("gateway_requests_total 1");
        assertThat(text).contains("gateway_rejects_total 1");
        assertThat(text).contains("order_submitted_total 1");
        assertThat(text).contains("matching_trades_total 1");
        assertThat(text).contains("account_settlements_total 1");
        assertThat(text).contains("shadow_lag_events 7");
        assertThat(text).contains("shadow_mismatch_total 1");
        assertThat(text).contains("# TYPE gateway_requests_total counter");
    }
}