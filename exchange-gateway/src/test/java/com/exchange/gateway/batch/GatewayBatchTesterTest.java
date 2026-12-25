package com.exchange.gateway.batch;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.api.TradeFill;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;
import com.exchange.gateway.order.GatewayOrderHandler;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class GatewayBatchTesterTest {

    private static final class StubHandler implements GatewayOrderHandler {
        private final List<Long> orderIds = new ArrayList<>();
        private final List<Long> requestedOrderIds = new ArrayList<>();
        private final AtomicLong orderIdSequence;
        private final boolean rejectOdd;

        StubHandler(boolean rejectOdd) {
            this(rejectOdd, 1L);
        }

        StubHandler(boolean rejectOdd, long firstOrderId) {
            this.rejectOdd = rejectOdd;
            this.orderIdSequence = new AtomicLong(firstOrderId - 1L);
        }

        @Override
        public OrderResult submit(OrderRequest request) {
            requestedOrderIds.add(request.orderId());
            long orderId = orderIdSequence.incrementAndGet();
            orderIds.add(orderId);
            if (rejectOdd && orderId % 2L == 1L) {
                return OrderResult.rejected(
                        orderId, request.userId(), request.symbolId(),
                        RejectReason.INSUFFICIENT_FUNDS.code());
            }
            TradeFill fill = new TradeFill(
                    orderId * 10L, request.symbolId(), request.price(), request.quantity(),
                    orderId, orderId - 1L, Side.BUY.code());
            return new OrderResult(
                    true, RejectReason.NONE.code(), orderId, request.userId(),
                    request.symbolId(), request.side(), request.price(), request.quantity(),
                    request.quantity(), 0L, OrderStatus.FILLED.code(), List.of(fill));
        }

        @Override
        public OrderResult cancel(long orderId, long userId, int symbolId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public OrderQueryResult query(OrderQueryRequest request) {
            return OrderQueryResult.empty();
        }
    }

    @Test
    void loopsFormalSubmitAndAggregatesResults() {
        StubHandler handler = new StubHandler(true, 1_000L);
        BatchTestResult result = new GatewayBatchTester(handler).batchTest(
                new BatchTestRequest(10, 101L, 1, Side.BUY.code(), 100L, 1L, "unit-"));

        assertThat(handler.requestedOrderIds).containsOnly(0L);
        assertThat(handler.orderIds).containsExactly(
                1_000L, 1_001L, 1_002L, 1_003L, 1_004L,
                1_005L, 1_006L, 1_007L, 1_008L, 1_009L);
        assertThat(result.requested()).isEqualTo(10);
        assertThat(result.submitted()).isEqualTo(10);
        assertThat(result.accepted()).isEqualTo(5);
        assertThat(result.rejected()).isEqualTo(5);
        assertThat(result.trades()).isEqualTo(5);
        assertThat(result.rejectReasons())
                .containsEntry(RejectReason.INSUFFICIENT_FUNDS.code(), 5L);
        assertThat(result.elapsedNanos()).isPositive();
        assertThat(result.p50Nanos()).isPositive();
        assertThat(result.p99Nanos()).isGreaterThanOrEqualTo(result.p50Nanos());
    }

    @Test
    void systemAssignsDisjointOrderIdsAcrossBatches() {
        StubHandler handler = new StubHandler(false);
        GatewayBatchTester tester = new GatewayBatchTester(handler);
        tester.batchTest(new BatchTestRequest(3, 101L, 1, Side.SELL.code(), 100L, 1L, "a-"));
        tester.batchTest(new BatchTestRequest(3, 101L, 1, Side.SELL.code(), 100L, 1L, "b-"));

        assertThat(handler.requestedOrderIds).containsOnly(0L);
        assertThat(handler.orderIds).hasSize(6);
        assertThat(handler.orderIds.get(0)).isLessThan(handler.orderIds.get(3));
        assertThat(handler.orderIds.get(2)).isLessThan(handler.orderIds.get(3));
    }

    @Test
    void httpEndpointRunsBatch() throws Exception {
        StubHandler handler = new StubHandler(false);
        try (BatchTestHttpServer server = BatchTestHttpServer.start(
                "127.0.0.1", 0, handler, 100, 1)) {
            URI uri = URI.create("http://127.0.0.1:" + server.port()
                    + "/batchTest?orders=4&userId=101&symbolId=1&side=BUY&price=100&quantity=1");
            HttpResponse<String> response = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(uri).POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.body()).contains("\"requested\":4")
                    .contains("\"accepted\":4")
                    .contains("\"rejected\":0");
            assertThat(handler.orderIds).hasSize(4);
        }
    }
}
