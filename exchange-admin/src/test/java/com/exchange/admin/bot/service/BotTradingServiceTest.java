package com.exchange.admin.bot.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.admin.auth.JwtTokenService;
import com.exchange.admin.bot.config.BotProperties;
import com.exchange.admin.bot.service.BinanceMarketClient.Quote;
import com.exchange.admin.bot.service.BinanceMarketClient.TestResult;
import com.exchange.admin.bot.service.BotTradingService.EnableResult;
import com.exchange.admin.store.AdminStores;
import com.exchange.admin.trade.GatewayOrderClient;
import com.exchange.admin.trade.MarketCatalog;
import com.exchange.admin.trade.TradeGatewayUnavailableException;
import com.exchange.admin.web.AdminDtos;
import com.exchange.common.market.OrderType;
import com.exchange.common.market.Side;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class BotTradingServiceTest {

    private static final String SECRET =
            "unit-test-jwt-secret-must-be-at-least-32-bytes-long-0123456789";
    private static final String ISSUER = "test-issuer";
    private static final JwtTokenService TOKENS = new JwtTokenService(
            SECRET, Duration.ofMinutes(120), ISSUER, Clock.systemUTC());

    private static String tokenFor(long userId) {
        return TOKENS.issue(userId, "user" + userId, "User " + userId).token();
    }

    private static BotProperties properties(boolean enabled, List<String> symbols) {
        return properties(enabled, symbols, 500L);
    }

    private static BotProperties properties(
            boolean enabled, List<String> symbols, long orderIntervalMs) {
        return new BotProperties(
                enabled,
                9001L,
                symbols,
                orderIntervalMs,
                new BigDecimal("100"),
                Map.of("USDT", new BigDecimal("1000000")),
                new BotProperties.Binance(null, null, null, 0, 0, 0, 0));
    }

    private static final class SymbolStore implements AdminStores.SymbolStore {
        final List<AdminDtos.SymbolView> symbols = new ArrayList<>(List.of(
                new AdminDtos.SymbolView(1L, "BTC-USDT", "BTC", "USDT", 2, 8, 1, 1, 1),
                new AdminDtos.SymbolView(2L, "ETH-USDT", "ETH", "USDT", 2, 8, 1, 1, 1)));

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

    private static final class CurrencyStore implements AdminStores.CurrencyStore {
        @Override
        public List<AdminDtos.CurrencyView> listCurrencies() {
            return List.of(
                    new AdminDtos.CurrencyView(0, "BTC", "比特币", 8, 8, 1, 1),
                    new AdminDtos.CurrencyView(1, "USDT", "泰达币", 2, 10, 1, 2),
                    new AdminDtos.CurrencyView(2, "ETH", "以太坊", 8, 8, 1, 3));
        }

        @Override
        public Optional<AdminDtos.CurrencyView> findCurrencyById(int currencyId) {
            return Optional.empty();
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
                    + price + ":" + quantity + ":" + amount + ":"
                    + (clientOrderId != null && clientOrderId.startsWith("bot-")));
            if (failure != null) {
                throw failure;
            }
            return next;
        }

        @Override
        public Ack cancelOrder(long orderId, long userId, int symbolId, String clientOrderId) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class StubMarketClient extends BinanceMarketClient {
        TestResult test = new TestResult(true, 12L, null);
        final Map<String, Quote> quotes = new HashMap<>();
        final CountDownLatch firstQuoteCall = new CountDownLatch(1);
        volatile boolean connected;
        int connects;
        int disconnects;

        StubMarketClient(BotProperties properties) {
            super(properties);
        }

        @Override
        public TestResult testConnection() {
            return test;
        }

        @Override
        public synchronized void connect() {
            connected = true;
            connects++;
        }

        @Override
        public synchronized void disconnect() {
            connected = false;
            disconnects++;
        }

        @Override
        public boolean connected() {
            return connected;
        }

        @Override
        public Quote quote(String symbol) {
            firstQuoteCall.countDown();
            return quotes.get(symbol);
        }

        @Override
        public Map<String, Quote> quotes() {
            return Map.copyOf(quotes);
        }

        @Override
        public String proxyDescription() {
            return "test-proxy";
        }

        @Override
        public String lastError() {
            return null;
        }
    }

    private static BotTradingService service(
            BotProperties properties, StubMarketClient market, SymbolStore symbols,
            StubGateway gateway) {
        return service(properties, market, symbols, gateway, TOKENS);
    }

    private static BotTradingService service(
            BotProperties properties, StubMarketClient market, SymbolStore symbols,
            StubGateway gateway, JwtTokenService tokens) {
        return new BotTradingService(
                properties,
                market,
                MarketCatalog.of(
                        List.of("BTC", "USDT", "ETH"), List.of("BTC-USDT", "ETH-USDT")),
                symbols,
                new CurrencyStore(),
                gateway,
                tokens);
    }

    /** 开启自动交易并等待调度线程完成首次 tick（此时行情为空，不会下单）。 */
    private static void enableAndAwaitFirstTick(
            BotTradingService service, StubMarketClient market, String token) throws Exception {
        EnableResult result = service.enable(token);
        assertThat(result.success()).isTrue();
        assertThat(market.firstQuoteCall.await(2, TimeUnit.SECONDS)).isTrue();
    }

    private static Quote quote(String symbol, String price) {
        Instant now = Instant.now();
        return new Quote(symbol, new BigDecimal(price), now, now);
    }

    @Test
    void enableRejectedWhenBinanceUnreachable() {
        BotProperties props = properties(true, List.of("BTC-USDT"));
        StubMarketClient market = new StubMarketClient(props);
        market.test = new TestResult(false, 5L, "ConnectException: timeout");
        StubGateway gateway = new StubGateway();
        BotTradingService service = service(props, market, new SymbolStore(), gateway);
        try {
            EnableResult result = service.enable(tokenFor(9001));

            assertThat(result.success()).isFalse();
            assertThat(result.reason()).isEqualTo("BINANCE_UNREACHABLE");
            assertThat(service.trading()).isFalse();
            assertThat(market.connects).isZero();
        } finally {
            service.shutdown();
        }
    }

    @Test
    void enableRejectedWhenSymbolNotTrading() {
        BotProperties props = properties(true, List.of("DOGE-USDT"));
        StubMarketClient market = new StubMarketClient(props);
        BotTradingService service = service(props, market, new SymbolStore(), new StubGateway());
        try {
            EnableResult result = service.enable(tokenFor(9001));

            assertThat(result.success()).isFalse();
            assertThat(result.reason()).isEqualTo("SYMBOL_NOT_TRADING");
            assertThat(market.connects).isZero();
        } finally {
            service.shutdown();
        }
    }

    @Test
    void enableRejectedWithoutOrWithInvalidToken() {
        BotProperties props = properties(true, List.of("BTC-USDT"));
        StubMarketClient market = new StubMarketClient(props);
        BotTradingService service = service(props, market, new SymbolStore(), new StubGateway());
        String expiredToken = new JwtTokenService(
                        SECRET, Duration.ofMinutes(1), ISSUER,
                        Clock.fixed(Instant.now().minusSeconds(600), ZoneOffset.UTC))
                .issue(9001L, "bot", "Bot").token();
        try {
            EnableResult missing = service.enable(null);
            assertThat(missing.success()).isFalse();
            assertThat(missing.reason()).isEqualTo("TOKEN_REQUIRED");

            EnableResult blank = service.enable("   ");
            assertThat(blank.success()).isFalse();
            assertThat(blank.reason()).isEqualTo("TOKEN_REQUIRED");

            EnableResult malformed = service.enable("not-a-jwt");
            assertThat(malformed.success()).isFalse();
            assertThat(malformed.reason()).isEqualTo("INVALID_TOKEN");

            EnableResult expired = service.enable(expiredToken);
            assertThat(expired.success()).isFalse();
            assertThat(expired.reason()).isEqualTo("INVALID_TOKEN");

            assertThat(service.trading()).isFalse();
            assertThat(market.connects).isZero();
        } finally {
            service.shutdown();
        }
    }

    @Test
    void enableStartsMarketConnectionAndDisableStopsIt() throws Exception {
        BotProperties props = properties(true, List.of("BTC-USDT"), 60_000L);
        StubMarketClient market = new StubMarketClient(props);
        BotTradingService service = service(props, market, new SymbolStore(), new StubGateway());
        try {
            EnableResult result = service.enable(tokenFor(7001));

            assertThat(result.success()).isTrue();
            assertThat(result.binanceLatencyMs()).isEqualTo(12L);
            assertThat(service.trading()).isTrue();
            assertThat(service.authorizedUserId()).isEqualTo(7001L);
            assertThat(market.connects).isEqualTo(1);

            service.disable();
            assertThat(service.trading()).isFalse();
            assertThat(service.authorizedUserId()).isEqualTo(9001L);
            assertThat(market.disconnects).isEqualTo(1);
        } finally {
            service.shutdown();
        }
    }

    @Test
    void placesAlternatingLimitOrdersUnderTokenUserThroughGatewayTcpContract() throws Exception {
        BotProperties props = properties(true, List.of("BTC-USDT"), 60_000L);
        StubMarketClient market = new StubMarketClient(props);
        StubGateway gateway = new StubGateway();
        BotTradingService service = service(props, market, new SymbolStore(), gateway);
        try {
            enableAndAwaitFirstTick(service, market, tokenFor(7001));
            market.quotes.put("BTC-USDT", quote("BTC-USDT", "50000"));

            service.placeOne("BTC-USDT");
            service.placeOne("BTC-USDT");

            // 下单用户取自登录 Token（7001），而不是配置的默认机器人用户 9001。
            // 100 USDT / 50000 = 0.002 BTC -> 200000（qtyScale=8）；价格 50000 -> 5000000（priceScale=2）
            assertThat(gateway.calls).containsExactly(
                    "submit:7001:1:" + Side.BUY.code() + ":" + OrderType.LIMIT.code()
                            + ":5000000:200000:0:true",
                    "submit:7001:1:" + Side.SELL.code() + ":" + OrderType.LIMIT.code()
                            + ":5000000:200000:0:true");
            assertThat(service.ordersPlaced()).isEqualTo(2);
            assertThat(service.ordersRejected()).isZero();
            assertThat(service.lastOrderAt()).isNotNull();
            assertThat(service.lastError()).isNull();

            gateway.next = GatewayOrderClient.Ack.rejected("INSUFFICIENT_FUNDS", 0L);
            service.placeOne("BTC-USDT");
            assertThat(service.ordersPlaced()).isEqualTo(2);
            assertThat(service.ordersRejected()).isEqualTo(1);
            assertThat(service.lastError()).contains("INSUFFICIENT_FUNDS");
            // 业务拒绝不算异常，自动交易继续运行。
            assertThat(service.trading()).isTrue();
        } finally {
            service.shutdown();
        }
    }

    @Test
    void skipsOrderWithoutFreshQuote() throws Exception {
        BotProperties props = properties(true, List.of("BTC-USDT"), 60_000L);
        StubMarketClient market = new StubMarketClient(props);
        StubGateway gateway = new StubGateway();
        BotTradingService service = service(props, market, new SymbolStore(), gateway);
        try {
            enableAndAwaitFirstTick(service, market, tokenFor(7001));
            service.placeOne("BTC-USDT");

            assertThat(gateway.calls).isEmpty();
            assertThat(service.ordersPlaced()).isZero();
            assertThat(service.ordersRejected()).isZero();
        } finally {
            service.shutdown();
        }
    }

    @Test
    void abortsTradingWhenOrderThrowsException() throws Exception {
        BotProperties props = properties(true, List.of("BTC-USDT"), 60_000L);
        StubMarketClient market = new StubMarketClient(props);
        StubGateway gateway = new StubGateway();
        BotTradingService service = service(props, market, new SymbolStore(), gateway);
        try {
            enableAndAwaitFirstTick(service, market, tokenFor(7001));
            market.quotes.put("BTC-USDT", quote("BTC-USDT", "50000"));
            gateway.failure = new TradeGatewayUnavailableException(
                    "GATEWAY_UNAVAILABLE", "无法连接 Gateway TCP");

            service.safeTick();

            assertThat(service.trading()).isFalse();
            assertThat(service.authorizedUserId()).isEqualTo(9001L);
            assertThat(market.disconnects).isEqualTo(1);
            assertThat(service.ordersRejected()).isEqualTo(1);
            assertThat(service.lastError())
                    .contains("下单异常")
                    .contains("已中止")
                    .contains("无法连接 Gateway TCP");
            assertThat(gateway.calls).hasSize(1);

            // 中止后调度再次触发也不会继续下单。
            service.safeTick();
            assertThat(gateway.calls).hasSize(1);
        } finally {
            service.shutdown();
        }
    }

    @Test
    void disabledModuleRejectsEnable() {
        BotProperties props = properties(false, List.of("BTC-USDT"));
        StubMarketClient market = new StubMarketClient(props);
        BotTradingService service = service(props, market, new SymbolStore(), new StubGateway());
        try {
            EnableResult result = service.enable(null);

            assertThat(result.success()).isFalse();
            assertThat(result.reason()).isEqualTo("BOT_DISABLED");
        } finally {
            service.shutdown();
        }
    }
}
