package com.exchange.admin.trade;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.exchange.admin.rpc.AccountRpcPort;
import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import com.exchange.admin.web.ApiExceptionHandler;
import com.exchange.common.market.Side;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class TradeCompatControllerTest {

    private static final class SymbolStore implements AdminStores.SymbolStore {
        private final List<AdminDtos.SymbolView> symbols = List.of(
                new AdminDtos.SymbolView(1L, "BTC-USDT", "BTC", "USDT", 2, 8, 1, 1, 1),
                new AdminDtos.SymbolView(2L, "ETH-USDT", "ETH", "USDT", 2, 8, 1, 1, 1));

        @Override
        public AdminDtos.SymbolView createSymbol(
                String symbol, String baseAsset, String quoteAsset,
                int priceScale, int qtyScale, long tickSize, long lotSize) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<AdminDtos.SymbolView> listSymbols(int page, int size) {
            return symbols;
        }

        @Override
        public long countSymbols() {
            return symbols.size();
        }

        @Override
        public Optional<AdminDtos.SymbolView> findBySymbol(String symbol) {
            return symbols.stream().filter(view -> view.symbol().equals(symbol)).findFirst();
        }
    }

    private static final class StubGateway implements GatewayOrderClient {
        final List<String> calls = new ArrayList<>();
        Ack next = Ack.accepted(42L);
        RuntimeException failure;

        @Override
        public Ack submitOrder(
                long userId, int symbolId, byte side, byte orderType,
                long price, long quantity, long amount, String clientOrderId) {
            calls.add("submit:" + userId + ":" + symbolId + ":" + side + ":" + orderType + ":"
                    + price + ":" + quantity + ":" + amount + ":" + clientOrderId);
            if (failure != null) {
                throw failure;
            }
            return next;
        }

        @Override
        public Ack cancelOrder(long orderId, long userId, int symbolId, String clientOrderId) {
            calls.add("cancel:" + orderId + ":" + userId + ":" + symbolId + ":" + clientOrderId);
            if (failure != null) {
                throw failure;
            }
            return next;
        }
    }

    private static final class StubAccountRpc implements AccountRpcPort {
        final List<String> deposits = new ArrayList<>();

        @Override
        public DepositAck deposit(long userId, int accountId, long amount) {
            deposits.add(userId + ":" + accountId + ":" + amount);
            return new DepositAck(RESULT_OK, accountId, amount);
        }
    }

    private static MockMvc mockMvc(StubGateway gateway, StubAccountRpc accountRpc) {
        TradeCompatService service = new TradeCompatService(
                MarketCatalog.of(List.of("BTC", "USDT", "ETH"), List.of("BTC-USDT", "ETH-USDT")),
                new SymbolStore(), gateway, accountRpc);
        return MockMvcBuilders.standaloneSetup(new TradeCompatController(service))
                .setControllerAdvice(new ApiExceptionHandler())
                .build();
    }

    @Test
    void placesLimitOrderThroughTcpBridge() throws Exception {
        StubGateway gateway = new StubGateway();
        MockMvc mvc = mockMvc(gateway, new StubAccountRpc());

        mvc.perform(post("/api/trade/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"requestId\":\"req-1\",\"userId\":101,\"symbol\":\"btc/usdt\","
                                + "\"side\":\"BUY\",\"type\":\"LIMIT\",\"price\":10000,\"quantity\":100000000}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.orderId").value(42))
                .andExpect(jsonPath("$.requestId").value("req-1"))
                .andExpect(jsonPath("$.symbol").value("BTC-USDT"));

        assertThat(gateway.calls).containsExactly(
                "submit:101:1:" + Side.BUY.code() + ":0:10000:100000000:0:req-1");
    }

    @Test
    void acceptedPlaceOrderReturnsClientOrderIdWithoutGatewayOrderId() throws Exception {
        StubGateway gateway = new StubGateway();
        gateway.next = GatewayOrderClient.Ack.accepted(0L, "req-9");
        MockMvc mvc = mockMvc(gateway, new StubAccountRpc());

        mvc.perform(post("/api/trade/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"requestId\":\"req-9\",\"userId\":101,\"symbol\":\"BTC-USDT\","
                                + "\"side\":\"BUY\",\"type\":\"LIMIT\",\"price\":10000,\"quantity\":1}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.requestId").value("req-9"))
                .andExpect(jsonPath("$.orderId").value(org.hamcrest.Matchers.nullValue()))
                .andExpect(jsonPath("$.symbol").value("BTC-USDT"));
    }

    @Test
    void validatesAndForwardsMarketOrders() throws Exception {
        StubGateway gateway = new StubGateway();
        StubAccountRpc accountRpc = new StubAccountRpc();
        MockMvc mvc = mockMvc(gateway, accountRpc);

        // 市价买必须不带价格且必须携带计价币预算 amount。
        mvc.perform(post("/api/trade/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"requestId\":\"req-2\",\"userId\":101,\"symbol\":\"BTC-USDT\","
                                + "\"side\":\"BUY\",\"type\":\"MARKET\",\"price\":10000,"
                                + "\"quantity\":1,\"amount\":1010000}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.reason").value("PRICE_NOT_ALLOWED_FOR_MARKET"));
        mvc.perform(post("/api/trade/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"requestId\":\"req-2b\",\"userId\":101,\"symbol\":\"BTC-USDT\","
                                + "\"side\":\"BUY\",\"type\":\"MARKET\",\"price\":0,\"quantity\":1}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.reason").value("AMOUNT_REQUIRED_FOR_MARKET_BUY"));
        assertThat(gateway.calls).isEmpty();

        mvc.perform(post("/api/trade/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"requestId\":\"req-2c\",\"userId\":101,\"symbol\":\"BTC-USDT\","
                                + "\"side\":\"BUY\",\"type\":\"MARKET\",\"price\":0,"
                                + "\"quantity\":1,\"amount\":1010000}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));
        assertThat(gateway.calls).containsExactly(
                "submit:101:1:" + Side.BUY.code() + ":1:0:1:1010000:req-2c");

        gateway.calls.clear();
        gateway.next = GatewayOrderClient.Ack.rejected("INSUFFICIENT_FUNDS", 0L);
        mvc.perform(post("/api/trade/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"requestId\":\"req-3\",\"userId\":101,\"symbol\":\"BTC-USDT\","
                                + "\"side\":\"SELL\",\"type\":\"LIMIT\",\"price\":10000,\"quantity\":1}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.reason").value("INSUFFICIENT_FUNDS"));
    }

    @Test
    void mapsGatewayUnavailableTo503WithReason() throws Exception {
        StubGateway gateway = new StubGateway();
        gateway.failure = new TradeGatewayUnavailableException(
                "GATEWAY_UNAVAILABLE", "cannot connect");
        MockMvc mvc = mockMvc(gateway, new StubAccountRpc());

        mvc.perform(post("/api/trade/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"requestId\":\"req-4\",\"userId\":101,\"symbol\":\"BTC-USDT\","
                                + "\"side\":\"BUY\",\"type\":\"LIMIT\",\"price\":10000,\"quantity\":1}"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.reason").value("GATEWAY_UNAVAILABLE"));
    }

    @Test
    void cancelsOrderThroughTcpBridge() throws Exception {
        StubGateway gateway = new StubGateway();
        gateway.next = GatewayOrderClient.Ack.accepted(77L);
        MockMvc mvc = mockMvc(gateway, new StubAccountRpc());

        mvc.perform(post("/api/trade/orders/cancel")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"requestId\":\"req-5\",\"userId\":101,\"symbol\":\"BTC-USDT\","
                                + "\"orderId\":77}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.orderId").value(77));

        assertThat(gateway.calls).containsExactly("cancel:77:101:1:req-5");
    }

    @Test
    void rechargesUsingLedgerScales() throws Exception {
        StubGateway gateway = new StubGateway();
        StubAccountRpc accountRpc = new StubAccountRpc();
        MockMvc mvc = mockMvc(gateway, accountRpc);

        mvc.perform(post("/api/trade/recharges")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"userId\":1001,\"currency\":\"USDT\",\"amount\":1000000}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.currency").value("USDT"))
                .andExpect(jsonPath("$.scale").value(10))
                .andExpect(jsonPath("$.displayAmount").value(1000000))
                .andExpect(jsonPath("$.amount").value(1000000L * 10_000_000_000L));

        mvc.perform(post("/api/trade/recharges")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"userId\":1001,\"currency\":\"BTC\",\"amount\":2}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.scale").value(8));

        assertThat(accountRpc.deposits).containsExactly(
                "1001:1:10000000000000000", "1001:0:200000000");
    }
}
