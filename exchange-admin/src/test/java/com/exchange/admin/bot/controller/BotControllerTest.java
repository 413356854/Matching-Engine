package com.exchange.admin.bot.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.exchange.admin.auth.JwtTokenService;
import com.exchange.admin.bot.config.BotProperties;
import com.exchange.admin.bot.service.BinanceMarketClient;
import com.exchange.admin.bot.service.BinanceMarketClient.Quote;
import com.exchange.admin.bot.service.BotTradingService;
import com.exchange.admin.bot.service.BotTradingService.EnableResult;
import com.exchange.admin.web.ApiExceptionHandler;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class BotControllerTest {

    private static final String SECRET =
            "unit-test-jwt-secret-must-be-at-least-32-bytes-long-0123456789";
    private static final JwtTokenService TOKENS = new JwtTokenService(
            SECRET, Duration.ofMinutes(120), "test-issuer", Clock.systemUTC());

    private static BotProperties properties() {
        return new BotProperties(
                true,
                9001L,
                List.of("BTC-USDT", "ETH-USDT"),
                500L,
                new BigDecimal("100"),
                Map.of("USDT", new BigDecimal("1000000")),
                new BotProperties.Binance(null, null, null, 0, 0, 0, 0));
    }

    private static MockMvc mockMvc(BinanceMarketClient market, BotTradingService trading) {
        return MockMvcBuilders
                .standaloneSetup(new BotController(properties(), market, trading))
                .setControllerAdvice(new ApiExceptionHandler())
                .build();
    }

    @Test
    void statusReturnsQuotesAndCounters() throws Exception {
        BinanceMarketClient market = mock(BinanceMarketClient.class);
        BotTradingService trading = mock(BotTradingService.class);
        Instant receivedAt = Instant.parse("2026-12-22T01:02:03Z");
        when(market.quotes()).thenReturn(Map.of(
                "BTC-USDT", new Quote("BTC-USDT", new BigDecimal("65052.38"),
                        receivedAt, receivedAt)));
        when(market.connected()).thenReturn(true);
        when(market.proxyDescription()).thenReturn("系统代理（直连）");
        when(trading.trading()).thenReturn(false);
        when(trading.authorizedUserId()).thenReturn(9001L);
        when(trading.ordersPlaced()).thenReturn(3L);
        when(trading.ordersRejected()).thenReturn(1L);

        mockMvc(market, trading).perform(get("/api/v1/bot/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.enabled").value(true))
                .andExpect(jsonPath("$.trading").value(false))
                .andExpect(jsonPath("$.userId").value(9001))
                .andExpect(jsonPath("$.binanceConnected").value(true))
                .andExpect(jsonPath("$.quotes[0].symbol").value("BTC-USDT"))
                .andExpect(jsonPath("$.quotes[0].price").value("65052.38"))
                .andExpect(jsonPath("$.ordersPlaced").value(3))
                .andExpect(jsonPath("$.ordersRejected").value(1));
    }

    @Test
    void enableReturns503WhenBinanceUnreachable() throws Exception {
        BinanceMarketClient market = mock(BinanceMarketClient.class);
        BotTradingService trading = mock(BotTradingService.class);
        String token = TOKENS.issue(7L, "alice", "Alice").token();
        when(market.quotes()).thenReturn(Map.of());
        when(trading.enable(token)).thenReturn(new EnableResult(
                false, "BINANCE_UNREACHABLE", "币安测试接口不可达", 100L));

        mockMvc(market, trading).perform(post("/api/v1/bot/enable")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"token\":\"" + token + "\"}"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.reason").value("BINANCE_UNREACHABLE"));
    }

    @Test
    void enablePassesTokenFromBodyOrAuthorizationHeader() throws Exception {
        BinanceMarketClient market = mock(BinanceMarketClient.class);
        BotTradingService trading = mock(BotTradingService.class);
        String token = TOKENS.issue(7L, "alice", "Alice").token();
        when(market.quotes()).thenReturn(Map.of());
        when(market.connected()).thenReturn(true);
        when(trading.authorizedUserId()).thenReturn(7L);
        when(trading.enable(token)).thenReturn(new EnableResult(true, null, "自动交易已开启", 5L));
        when(trading.trading()).thenReturn(true);

        mockMvc(market, trading).perform(post("/api/v1/bot/enable")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"token\":\"" + token + "\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.trading").value(true))
                .andExpect(jsonPath("$.userId").value(7));
        verify(trading).enable(token);

        // 请求体缺省时回退读取 Authorization: Bearer 头。
        mockMvc(market, trading).perform(post("/api/v1/bot/enable")
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));
    }

    @Test
    void enableReturns401WhenTokenMissingOrInvalid() throws Exception {
        BinanceMarketClient market = mock(BinanceMarketClient.class);
        BotTradingService trading = mock(BotTradingService.class);
        when(market.quotes()).thenReturn(Map.of());
        when(trading.enable(null)).thenReturn(new EnableResult(
                false, "TOKEN_REQUIRED", "开启自动交易需要登录 Token", 0));
        when(trading.enable("bad")).thenReturn(new EnableResult(
                false, "INVALID_TOKEN", "登录 Token 无效或已过期", 0));

        mockMvc(market, trading).perform(post("/api/v1/bot/enable"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.reason").value("TOKEN_REQUIRED"));

        mockMvc(market, trading).perform(post("/api/v1/bot/enable")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"token\":\"bad\"}"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.reason").value("INVALID_TOKEN"));
    }

    @Test
    void enableAndDisableReturnCurrentState() throws Exception {
        BinanceMarketClient market = mock(BinanceMarketClient.class);
        BotTradingService trading = mock(BotTradingService.class);
        String token = TOKENS.issue(7L, "alice", "Alice").token();
        when(market.quotes()).thenReturn(Map.of());
        when(market.connected()).thenReturn(true);
        when(trading.authorizedUserId()).thenReturn(7L);
        when(trading.enable(any(String.class)))
                .thenReturn(new EnableResult(true, null, "自动交易已开启", 5L));
        when(trading.trading()).thenReturn(true);

        mockMvc(market, trading).perform(post("/api/v1/bot/enable")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"token\":\"" + token + "\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.trading").value(true));

        when(trading.trading()).thenReturn(false);
        mockMvc(market, trading).perform(post("/api/v1/bot/disable"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.message").value("自动交易已关闭"))
                .andExpect(jsonPath("$.trading").value(false));
    }
}
