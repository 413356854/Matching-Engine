package com.exchange.bootstrap.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryResult;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;
import org.junit.jupiter.api.Test;

class WalConsumedHttpHandlerTest {

    @Test
    void returnsOrderAndAccountSequencesAndValidatesParameters() throws Exception {
        WalConsumedHttpHandler handler = new WalConsumedHttpHandler(
                (model, slot) -> {
                    if (model == WalConsumedModel.ORDER_SLOT && slot == 0) {
                        return WalConsumedQueryResult.orderSlot(0, 11L, 12L, 13L, 14L, 15L);
                    }
                    if (model == WalConsumedModel.ACCOUNT_SLOT && slot == 1) {
                        return WalConsumedQueryResult.accountSlot(1, 21L, 23L);
                    }
                    throw new IllegalArgumentException("slot out of range: " + slot);
                });
        try (MetricsHttpServer server = MetricsHttpServer.start(
                0, Map.of(), Map.of("/wal/consumed", handler))) {
            String base = "http://127.0.0.1:" + server.port() + "/wal/consumed";
            HttpClient client = HttpClient.newHttpClient();

            HttpResponse<String> order = get(client, base + "?model=orderSlot&slot=0");
            assertThat(order.statusCode()).isEqualTo(200);
            assertThat(order.headers().firstValue("Content-Type").orElse(""))
                    .contains("application/json");
            assertThat(order.body()).isEqualTo(
                    "{\"model\":\"orderSlot\",\"slot\":0,"
                            + "\"orderInsertConsumedSeq\":11,"
                            + "\"orderUpdateConsumedSeq\":12,"
                            + "\"orderCancelConsumedSeq\":13,"
                            + "\"orderFreezeAckConsumedSeq\":14,"
                            + "\"orderDistributedSeq\":15}");

            HttpResponse<String> account = get(client, base + "?model=account&slot=1");
            assertThat(account.statusCode()).isEqualTo(200);
            assertThat(account.body()).isEqualTo(
                    "{\"model\":\"accountSlot\",\"slot\":1,\"accountConsumedSeq\":21,"
                            + "\"accountDistributedSeq\":23}");

            assertThat(get(client, base + "?slot=0").statusCode()).isEqualTo(400);
            assertThat(get(client, base + "?model=orderSlot").statusCode()).isEqualTo(400);
            assertThat(get(client, base + "?model=unknown&slot=0").statusCode())
                    .isEqualTo(400);
            assertThat(get(client, base + "?model=orderSlot&slot=x").statusCode())
                    .isEqualTo(400);
            HttpResponse<String> outOfRange = get(
                    client, base + "?model=orderSlot&slot=99");
            assertThat(outOfRange.statusCode()).isEqualTo(400);
            assertThat(outOfRange.body()).contains("slot out of range");

            HttpResponse<String> post = client.send(
                    HttpRequest.newBuilder(URI.create(base + "?model=orderSlot&slot=0"))
                            .POST(HttpRequest.BodyPublishers.noBody())
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(post.statusCode()).isEqualTo(405);
            assertThat(post.headers().firstValue("Allow").orElse("")).contains("GET");
        }
    }

    private static HttpResponse<String> get(HttpClient client, String url) throws Exception {
        return client.send(
                HttpRequest.newBuilder(URI.create(url)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
