package com.exchange.admin.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.exchange.admin.rpc.OrderQueryPort;
import com.exchange.admin.rpc.OrderQueryUnavailableException;
import com.exchange.admin.service.LiveOrderQueryService;
import com.exchange.admin.store.AdminStores;
import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderSummary;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class AdminOrderControllerTest {

    private static final class SymbolStore implements AdminStores.SymbolStore {
        private final AdminDtos.SymbolView btc =
                new AdminDtos.SymbolView(1L, "BTC-USDT", "BTC", "USDT", 2, 8, 1, 1, 1);

        public AdminDtos.SymbolView createSymbol(
                String symbol, String baseAsset, String quoteAsset,
                int priceScale, int qtyScale, long tickSize, long lotSize) {
            throw new UnsupportedOperationException();
        }

        public List<AdminDtos.SymbolView> listSymbols(int page, int size) {
            return List.of(btc);
        }

        public long countSymbols() {
            return 1L;
        }

        public Optional<AdminDtos.SymbolView> findBySymbol(String symbol) {
            return btc.symbol().equals(symbol) ? Optional.of(btc) : Optional.empty();
        }

        @Override
        public Optional<AdminDtos.SymbolView> findById(long symbolId) {
            return symbolId == 1L ? Optional.of(btc) : Optional.empty();
        }
    }

    private static final class QueryPort implements OrderQueryPort {
        OrderQueryRequest lastRequest;
        RuntimeException failure;

        @Override
        public OrderQueryResult query(OrderQueryRequest request) {
            if (failure != null) {
                throw failure;
            }
            lastRequest = request;
            OrderSummary order = new OrderSummary(
                    7L, 10L, 1, Side.BUY.code(), 100L, 5L, 2L, 3L,
                    OrderStatus.PARTIALLY_FILLED.code(), 1_000L);
            return new OrderQueryResult(List.of(order), 1);
        }
    }

    private static MockMvc mockMvc(QueryPort port) {
        return MockMvcBuilders.standaloneSetup(new AdminOrderController(
                        new LiveOrderQueryService(new SymbolStore(), port)))
                .setControllerAdvice(new ApiExceptionHandler())
                .build();
    }

    @Test
    void queriesLiveOrdersBySymbolAndMapsFields() throws Exception {
        QueryPort port = new QueryPort();
        MockMvc mvc = mockMvc(port);

        mvc.perform(get("/api/admin/orders/live")
                        .param("symbol", "btc/usdt")
                        .param("status", "ACTIVE")
                        .param("page", "0")
                        .param("size", "20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total").value(1))
                .andExpect(jsonPath("$.items[0].orderId").value(7))
                .andExpect(jsonPath("$.items[0].userId").value(10))
                .andExpect(jsonPath("$.items[0].symbolId").value(1))
                .andExpect(jsonPath("$.items[0].symbol").value("BTC-USDT"))
                .andExpect(jsonPath("$.items[0].status").value("PARTIALLY_FILLED"))
                .andExpect(jsonPath("$.items[0].filledQuantity").value(2))
                .andExpect(jsonPath("$.items[0].remainingQuantity").value(3));

        int activeMask = (1 << OrderStatus.FREEZE_PENDING.code())
                | (1 << OrderStatus.NEW.code())
                | (1 << OrderStatus.PARTIALLY_FILLED.code());
        assertThat(port.lastRequest).isEqualTo(
                new OrderQueryRequest(0L, 1, activeMask, 0, 20));

        mvc.perform(get("/api/admin/orders/live")
                        .param("userId", "10")
                        .param("page", "1")
                        .param("size", "5"))
                .andExpect(status().isOk());
        assertThat(port.lastRequest).isEqualTo(new OrderQueryRequest(10L, 0, 0, 5, 5));
    }

    @Test
    void rejectsUnknownSymbolOrInvalidStatus() throws Exception {
        MockMvc mvc = mockMvc(new QueryPort());
        mvc.perform(get("/api/admin/orders/live").param("symbol", "NOPE-USDT"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/admin/orders/live").param("status", "BOGUS"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/admin/orders/live").param("userId", "0"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void mapsUnavailableOrderQueryTo503() throws Exception {
        QueryPort port = new QueryPort();
        port.failure = new OrderQueryUnavailableException("order service down");
        mockMvc(port).perform(get("/api/admin/orders/live"))
                .andExpect(status().isServiceUnavailable());
    }
}
