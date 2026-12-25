package com.exchange.admin.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.exchange.admin.rpc.HistoryQueryPort;
import com.exchange.admin.rpc.HistoryQueryUnavailableException;
import com.exchange.admin.service.HistoryQueryService;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class AdminHistoryControllerTest {

    private static final class Port implements HistoryQueryPort {
        OrderCriteria lastOrder;
        TradeCriteria lastTrade;
        FundsFlowCriteria lastFunds;
        RuntimeException failure;

        @Override
        public AdminDtos.PageResponse<AdminDtos.HistoryOrderView> orders(OrderCriteria criteria) {
            failIfNeeded();
            lastOrder = criteria;
            AdminDtos.HistoryOrderView item = new AdminDtos.HistoryOrderView(
                    42L, 101L, "BTCUSDT", "SELL", "CANCELED",
                    99L, 10L, 4L, 6L, 1_700_000_000_000_000L, 1_700_000_000_005_000L);
            return new AdminDtos.PageResponse<>(List.of(item), criteria.page(), criteria.size(), 1L);
        }

        @Override
        public AdminDtos.PageResponse<AdminDtos.HistoryTradeView> trades(TradeCriteria criteria) {
            failIfNeeded();
            lastTrade = criteria;
            AdminDtos.HistoryTradeView item = new AdminDtos.HistoryTradeView(
                    800_001L, "BTCUSDT", "BUY", 100L, 2L, 200L,
                    700_003L, 700_002L, 1_577_836_810_000_000L,
                    "TAKER", "BUY", 700_003L);
            return new AdminDtos.PageResponse<>(List.of(item), criteria.page(), criteria.size(), 1L);
        }

        @Override
        public AdminDtos.PageResponse<AdminDtos.HistoryFundsFlowView> fundsFlow(
                FundsFlowCriteria criteria) {
            failIfNeeded();
            lastFunds = criteria;
            AdminDtos.HistoryFundsFlowView item = new AdminDtos.HistoryFundsFlowView(
                    101L, 101L, "USDT", "FREEZE", 9L, 0L, 1_000L,
                    999_000L, 1_000L, 1_700_000_000_000_000L);
            return new AdminDtos.PageResponse<>(List.of(item), criteria.page(), criteria.size(), 1L);
        }

        private void failIfNeeded() {
            if (failure != null) {
                throw failure;
            }
        }
    }

    private static MockMvc mockMvc(Port port) {
        return MockMvcBuilders.standaloneSetup(
                        new AdminHistoryController(new HistoryQueryService(port)))
                .setControllerAdvice(new ApiExceptionHandler())
                .build();
    }

    @Test
    void queriesHistoryOrdersAndForwardsFilters() throws Exception {
        Port port = new Port();
        mockMvc(port).perform(get("/api/admin/history/orders")
                        .param("userId", "101")
                        .param("symbol", "BTC-USDT")
                        .param("status", "FILLED,CANCELED")
                        .param("orderId", "42")
                        .param("from", "2026-12-20T00:00:00Z")
                        .param("to", "2026-12-21")
                        .param("page", "1")
                        .param("size", "10"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.page").value(1))
                .andExpect(jsonPath("$.size").value(10))
                .andExpect(jsonPath("$.total").value(1))
                .andExpect(jsonPath("$.items[0].orderId").value(42))
                .andExpect(jsonPath("$.items[0].userId").value(101))
                .andExpect(jsonPath("$.items[0].symbol").value("BTCUSDT"))
                .andExpect(jsonPath("$.items[0].side").value("SELL"))
                .andExpect(jsonPath("$.items[0].status").value("CANCELED"))
                .andExpect(jsonPath("$.items[0].filledQuantity").value(4))
                .andExpect(jsonPath("$.items[0].remainingQuantity").value(6))
                .andExpect(jsonPath("$.items[0].createdAtMicros").value(1_700_000_000_000_000L));

        assertThat(port.lastOrder).isEqualTo(new HistoryQueryPort.OrderCriteria(
                101L, "BTC-USDT", "FILLED,CANCELED", 42L,
                "2026-12-20T00:00:00Z", "2026-12-21", 1, 10));
    }

    @Test
    void queriesTradesAndFundsFlow() throws Exception {
        Port port = new Port();
        MockMvc mvc = mockMvc(port);
        mvc.perform(get("/api/admin/history/trades")
                        .param("userId", "101")
                        .param("symbol", "BTCUSDT")
                        .param("orderId", "700003")
                        .param("tradeId", "800001")
                        .param("from", "2026-12-20")
                        .param("page", "0")
                        .param("size", "20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total").value(1))
                .andExpect(jsonPath("$.items[0].tradeId").value(800001))
                .andExpect(jsonPath("$.items[0].takerSide").value("BUY"))
                .andExpect(jsonPath("$.items[0].amount").value(200))
                .andExpect(jsonPath("$.items[0].takerOrderId").value(700003))
                .andExpect(jsonPath("$.items[0].makerOrderId").value(700002))
                .andExpect(jsonPath("$.items[0].executedAtMicros")
                        .value(1_577_836_810_000_000L))
                .andExpect(jsonPath("$.items[0].role").value("TAKER"))
                .andExpect(jsonPath("$.items[0].userSide").value("BUY"))
                .andExpect(jsonPath("$.items[0].userOrderId").value(700003));
        assertThat(port.lastTrade).isEqualTo(new HistoryQueryPort.TradeCriteria(
                101L, "BTCUSDT", 700_003L, 800_001L,
                "2026-12-20", null, 0, 20));

        mvc.perform(get("/api/admin/history/funds-flow")
                        .param("userId", "101")
                        .param("account", "USDT")
                        .param("op", "FREEZE,SETTLE")
                        .param("orderId", "9")
                        .param("tradeId", "800001")
                        .param("to", "2026-12-21")
                        .param("page", "0")
                        .param("size", "20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].eventId").value(101))
                .andExpect(jsonPath("$.items[0].userId").value(101))
                .andExpect(jsonPath("$.items[0].account").value("USDT"))
                .andExpect(jsonPath("$.items[0].op").value("FREEZE"))
                .andExpect(jsonPath("$.items[0].orderId").value(9))
                .andExpect(jsonPath("$.items[0].tradeId").value(0))
                .andExpect(jsonPath("$.items[0].amount").value(1000))
                .andExpect(jsonPath("$.items[0].availableAfter").value(999000))
                .andExpect(jsonPath("$.items[0].frozenAfter").value(1000))
                .andExpect(jsonPath("$.items[0].occurredAtMicros")
                        .value(1_700_000_000_000_000L));
        assertThat(port.lastFunds).isEqualTo(new HistoryQueryPort.FundsFlowCriteria(
                101L, "USDT", "FREEZE,SETTLE", 9L, 800_001L,
                null, "2026-12-21", 0, 20));
    }

    @Test
    void rejectsInvalidPagingAndIds() throws Exception {
        MockMvc mvc = mockMvc(new Port());
        mvc.perform(get("/api/admin/history/orders").param("size", "201"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/admin/history/orders").param("page", "-1"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/admin/history/orders").param("userId", "-1"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/admin/history/orders").param("orderId", "0"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/admin/history/trades").param("tradeId", "0"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/admin/history/funds-flow").param("tradeId", "0"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void mapsHistoryUnavailableTo503AndBadRequestTo400() throws Exception {
        Port port = new Port();
        port.failure = new IllegalArgumentException("invalid op: BOGUS");
        mockMvc(port).perform(get("/api/admin/history/funds-flow").param("op", "BOGUS"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value("invalid op: BOGUS"));

        Port unavailable = new Port();
        unavailable.failure = new HistoryQueryUnavailableException("history service down");
        mockMvc(unavailable).perform(get("/api/admin/history/orders"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.reason").value("HISTORY_QUERY_UNAVAILABLE"));
    }
}
