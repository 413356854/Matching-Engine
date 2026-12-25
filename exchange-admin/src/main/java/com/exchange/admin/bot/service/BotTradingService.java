package com.exchange.admin.bot.service;

import com.exchange.admin.auth.JwtTokenService;
import com.exchange.admin.bot.config.BotProperties;
import com.exchange.admin.store.AdminStores;
import com.exchange.admin.trade.GatewayOrderClient;
import com.exchange.admin.trade.MarketCatalog;
import com.exchange.admin.web.AdminDtos;
import com.exchange.common.market.OrderType;
import com.exchange.common.market.Side;
import io.jsonwebtoken.JwtException;
import jakarta.annotation.PreDestroy;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * 机器人自动交易：开启 / 关闭状态与按固定间隔下单。
 *
 * <p>开启时先调用币安测试接口；不可达直接拒绝。通过测试后建立 WebSocket 订阅并启动
 * 单线程调度器，每个间隔为每个配置交易对提交一笔限价单：
 * 价格 = 币安最新价（按交易对 {@code priceScale} 换算成最小单位），
 * 数量 = {@code order-notional / 最新价}（按 {@code quantityScale} 向下取整），
 * 买卖方向逐交易对交替。没有足够新的行情时跳过该交易对，不猜测价格。</p>
 *
 * <p>下单走本项目 <b>Gateway TCP 下单接口</b>：通过
 * {@link GatewayOrderClient#submitOrder} 把委托编码为 SBE {@code NewOrder} 帧发往
 * Gateway（默认 {@code 127.0.0.1:9090}），与 Admin 交易页兼容接口
 * {@code POST /api/trade/orders} 走完全相同的 TCP 链路。返回 {@code accepted} 只表示
 * Gateway 已写入 Order Submit WAL 队列，冻结 / 撮合结果异步体现在当前委托与历史委托中。</p>
 *
 * <p><b>身份授权</b>：开启自动交易时必须传入登录后的 JWT（{@link #enable(String)}），
 * 校验通过后以 Token 中的 {@code uid} 作为下单用户，并在每个调度周期重新校验 Token，
 * Token 失效或过期即中止交易。启动配置的 {@code app.bot.user-id} 只作为未授权状态的默认
 * 用户与启动充值用户。</p>
 *
 * <p><b>异常中止</b>：下单过程抛出运行时异常（Gateway 不可达 / 超时 / 协议异常等）时立即
 * 中止自动交易：停止调度、断开币安行情连接，并把原因写入 {@code lastError}。Gateway 明确
 * 返回的业务拒绝（如余额不足）只累计拒绝次数，不中止交易。</p>
 */
@Service
public class BotTradingService {

    private static final Logger log = LoggerFactory.getLogger(BotTradingService.class);

    private static final int STATUS_TRADING = 1;

    private final BotProperties properties;
    private final BinanceMarketClient marketClient;
    private final MarketCatalog market;
    private final AdminStores.SymbolStore symbolStore;
    private final AdminStores.CurrencyStore currencyStore;
    private final GatewayOrderClient gateway;
    private final JwtTokenService tokenService;

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "bot-trading");
                thread.setDaemon(true);
                return thread;
            });
    private final AtomicBoolean trading = new AtomicBoolean();
    private final Map<String, AtomicBoolean> buyNext = new ConcurrentHashMap<>();
    private final LongAdder ordersPlaced = new LongAdder();
    private final LongAdder ordersRejected = new LongAdder();

    private volatile ScheduledFuture<?> tickTask;
    private volatile Instant lastOrderAt;
    private volatile String lastError;
    /** 当前自动交易使用的登录授权身份；未开启时为 null。 */
    private volatile Authorization authorization;

    public BotTradingService(
            BotProperties properties,
            BinanceMarketClient marketClient,
            MarketCatalog market,
            AdminStores.SymbolStore symbolStore,
            AdminStores.CurrencyStore currencyStore,
            GatewayOrderClient gateway,
            JwtTokenService tokenService) {
        this.properties = properties;
        this.marketClient = marketClient;
        this.market = market;
        this.symbolStore = symbolStore;
        this.currencyStore = currencyStore;
        this.gateway = gateway;
        this.tokenService = tokenService;
    }

    /**
     * 使用登录后的 Token 开启自动交易。开启前先校验 Token 身份，再通过币安 REST 测试接口；
     * 开启后以 Token 中的用户 ID 下单，并在每个调度周期重新校验 Token。
     *
     * @param token 登录接口签发的 JWT（不含 {@code Bearer } 前缀）
     * @return 开启结果；已开启时幂等返回成功
     */
    public synchronized EnableResult enable(String token) {
        if (!properties.enabled()) {
            return new EnableResult(false, "BOT_DISABLED",
                    "机器人模块未启用（app.bot.enabled=false）", 0);
        }
        if (token == null || token.isBlank()) {
            return new EnableResult(false, "TOKEN_REQUIRED",
                    "开启自动交易需要登录 Token", 0);
        }
        String normalizedToken = token.strip();
        JwtTokenService.JwtPrincipal principal;
        try {
            principal = tokenService.parse(normalizedToken);
        } catch (JwtException | IllegalArgumentException e) {
            return new EnableResult(false, "INVALID_TOKEN",
                    "登录 Token 无效或已过期", 0);
        }
        if (trading.get()) {
            Authorization current = authorization;
            if (current != null && current.userId() == principal.userId()) {
                // 同一用户再次点击开启时刷新 Token，避免使用临近过期的旧授权。
                authorization = new Authorization(
                        principal.userId(), principal.username(), normalizedToken);
            }
            return new EnableResult(true, null, "自动交易已在运行", 0);
        }

        String invalidSymbol = firstUnavailableSymbol();
        if (invalidSymbol != null) {
            return new EnableResult(false, "SYMBOL_NOT_TRADING",
                    "机器人交易对不可用: " + invalidSymbol, 0);
        }

        BinanceMarketClient.TestResult test = marketClient.testConnection();
        if (!test.reachable()) {
            lastError = "币安测试接口不可达: " + test.error();
            log.warn("bot enable rejected: {} (url={}, proxy={})",
                    lastError, properties.binance().pingUrl(),
                    marketClient.proxyDescription());
            return new EnableResult(false, "BINANCE_UNREACHABLE",
                    "币安测试接口不可达，开启自动交易需要配置可访问币安的网络（代理）",
                    test.latencyMs());
        }

        authorization = new Authorization(
                principal.userId(), principal.username(), normalizedToken);
        marketClient.connect();
        trading.set(true);
        startTicker();
        lastError = null;
        return new EnableResult(true, null, "自动交易已开启", test.latencyMs());
    }

    /** 关闭自动交易并断开币安行情连接，同时清除登录授权；幂等。 */
    public synchronized void disable() {
        stopTrading();
    }

    public boolean trading() {
        return trading.get();
    }

    /** 当前自动交易使用的用户 ID（来自登录 Token）；未开启时回退为配置的默认用户。 */
    public long authorizedUserId() {
        Authorization current = authorization;
        return current == null ? properties.userId() : current.userId();
    }

    public long ordersPlaced() {
        return ordersPlaced.sum();
    }

    public long ordersRejected() {
        return ordersRejected.sum();
    }

    public Instant lastOrderAt() {
        return lastOrderAt;
    }

    public String lastError() {
        return lastError;
    }

    @PreDestroy
    public void shutdown() {
        disable();
        scheduler.shutdownNow();
    }

    private void startTicker() {
        ScheduledFuture<?> current = tickTask;
        if (current != null && !current.isCancelled()) {
            return;
        }
        tickTask = scheduler.scheduleAtFixedRate(
                this::safeTick, 0, properties.orderIntervalMs(), TimeUnit.MILLISECONDS);
    }

    /** 调度入口；package-private 便于单测直接驱动。 */
    void safeTick() {
        if (!trading.get()) {
            return;
        }
        try {
            verifyAuthorization();
        } catch (RuntimeException e) {
            abortTrading("自动交易授权失效，已中止: " + e.getMessage(), e);
            return;
        }
        try {
            tick();
        } catch (RuntimeException e) {
            ordersRejected.increment();
            abortTrading("机器人下单异常，自动交易已中止: " + e.getMessage(), e);
        }
    }

    /** 每个调度周期重新校验登录 Token，过期 / 签名变化即视为授权失效。 */
    private void verifyAuthorization() {
        Authorization current = authorization;
        if (current == null) {
            throw new IllegalStateException("缺少登录 Token 授权");
        }
        JwtTokenService.JwtPrincipal principal;
        try {
            principal = tokenService.parse(current.token());
        } catch (JwtException | IllegalArgumentException e) {
            throw new IllegalStateException("登录 Token 无效或已过期", e);
        }
        if (principal.userId() != current.userId()) {
            throw new IllegalStateException("登录 Token 身份与授权用户不一致");
        }
    }

    private void tick() {
        if (!trading.get()) {
            return;
        }
        for (String symbol : properties.symbols()) {
            if (!trading.get()) {
                return;
            }
            placeOne(symbol);
        }
    }

    /** 为一个交易对提交一笔限价单；package-private 便于单测直接驱动。 */
    void placeOne(String symbol) {
        Authorization current = authorization;
        if (current == null) {
            throw new IllegalStateException("自动交易未获得登录 Token 授权");
        }
        String normalized = MarketCatalog.normalizeSymbol(symbol);
        BinanceMarketClient.Quote quote = marketClient.quote(normalized);
        if (quote == null) {
            return;
        }
        AdminDtos.SymbolView pair = symbolStore.findBySymbol(normalized).orElse(null);
        if (pair == null || pair.status() != STATUS_TRADING) {
            lastError = normalized + " 交易对不存在或已停止交易";
            return;
        }
        int symbolId = market.symbolId(normalized);
        if (symbolId <= 0) {
            lastError = normalized + " 交易对未在 config/market.properties 注册";
            return;
        }

        long price = toSmallest(quote.price(), pair.priceScale());
        long quantity = quantityFor(pair, quote.price());
        if (price <= 0 || quantity <= 0) {
            lastError = normalized + " 下单价格或数量无效";
            return;
        }

        Side side = nextSide(normalized);
        String clientOrderId = "bot-" + UUID.randomUUID();
        // 下单异常（RuntimeException）不在此处吞掉：交给 safeTick 统一中止自动交易。
        GatewayOrderClient.Ack ack = gateway.submitOrder(
                current.userId(),
                symbolId,
                side.code(),
                OrderType.LIMIT.code(),
                price,
                quantity,
                0L,
                clientOrderId);
        if (ack.accepted()) {
            ordersPlaced.increment();
            lastOrderAt = Instant.now();
            lastError = null;
        } else {
            ordersRejected.increment();
            lastError = normalized + " 下单被拒绝: " + ack.reason();
            log.warn("bot order rejected: symbol={}, reason={}",
                    normalized, ack.reason());
        }
    }

    /** 中止自动交易：停止调度、清除授权、断开币安行情连接并记录原因。 */
    private synchronized void abortTrading(String reason, Throwable cause) {
        lastError = reason;
        stopTrading();
        log.warn("bot trading aborted: {}", reason, cause);
    }

    /** 调用方需持有本对象锁（enable / disable / abortTrading 均为 synchronized）。 */
    private void stopTrading() {
        trading.set(false);
        authorization = null;
        ScheduledFuture<?> task = tickTask;
        tickTask = null;
        if (task != null) {
            task.cancel(false);
        }
        marketClient.disconnect();
    }

    /** 展示价 × 10^scale，四舍五入到最小单位。 */
    private static long toSmallest(BigDecimal displayPrice, int scale) {
        return displayPrice.movePointRight(scale)
                .setScale(0, RoundingMode.HALF_UP)
                .longValueExact();
    }

    /**
     * 数量按「名义金额 / 最新价」计算，并按交易对数量精度向下取整。
     *
     * <p>Matching Flash 账本口径：基础币 rawScale = 交易对 quantityScale，计价币 rawScale =
     * priceScale + quantityScale，成交金额 = floor(price × quantity)（见 {@code Amounts}）。
     * 机器人的订单既可能做 maker 也可能做 taker，成交价是任一笔币安报价换算出的任意整数价格，
     * 因此数量额外对齐到 {@code 10^(priceScale + quantityScale - quoteRawScale)} 的整数倍
     * （默认配置下该指数为 0），保证任何成交价下价 × 量都精确落在计价币最小单位上。</p>
     */
    private long quantityFor(AdminDtos.SymbolView pair, BigDecimal price) {
        BigDecimal quantity = properties.orderNotional()
                .divide(price, pair.qtyScale(), RoundingMode.DOWN);
        long smallest = quantity.movePointRight(pair.qtyScale())
                .setScale(0, RoundingMode.DOWN)
                .longValueExact();
        if (smallest <= 0) {
            return 0;
        }

        int quoteRawScale = quoteRawScale(pair);
        int netScale = pair.priceScale() + pair.qtyScale() - quoteRawScale;
        if (netScale <= 0) {
            return smallest;
        }

        long step;
        try {
            step = pow10(netScale);
        } catch (ArithmeticException e) {
            return smallest;
        }
        return (smallest / step) * step;
    }

    /** 计价币在账本中的原始精度（exchange_currency.raw_scale）；查不到时按交易对精度推导。 */
    private int quoteRawScale(AdminDtos.SymbolView pair) {
        List<AdminDtos.CurrencyView> currencies = currencyStore.listCurrencies();
        if (currencies != null) {
            for (AdminDtos.CurrencyView currency : currencies) {
                if (currency.code().equalsIgnoreCase(pair.quoteAsset())) {
                    return currency.rawScale();
                }
            }
        }
        // 回退：Matching Flash 默认口径 计价币 rawScale = priceScale + qtyScale。
        return pair.priceScale() + pair.qtyScale();
    }

    private static long pow10(int exponent) {
        long value = 1L;
        for (int i = 0; i < exponent; i++) {
            value = Math.multiplyExact(value, 10L);
        }
        return value;
    }

    private Side nextSide(String symbol) {
        AtomicBoolean nextBuy = buyNext.computeIfAbsent(
                symbol, ignored -> new AtomicBoolean(true));
        if (nextBuy.compareAndSet(true, false)) {
            return Side.BUY;
        }
        nextBuy.set(true);
        return Side.SELL;
    }

    private String firstUnavailableSymbol() {
        List<String> symbols = properties.symbols();
        for (String symbol : symbols) {
            String normalized = MarketCatalog.normalizeSymbol(symbol);
            if (market.symbolId(normalized) <= 0) {
                return normalized;
            }
            AdminDtos.SymbolView pair = symbolStore.findBySymbol(normalized).orElse(null);
            if (pair == null || pair.status() != STATUS_TRADING) {
                return normalized;
            }
        }
        return null;
    }

    /**
     * 开启结果。
     *
     * @param success          是否成功
     * @param reason           失败原因码；成功时为 {@code null}
     * @param message          给前端的说明
     * @param binanceLatencyMs 币安测试接口耗时
     */
    public record EnableResult(boolean success, String reason, String message,
                               long binanceLatencyMs) {
    }

    /** 开启自动交易时由登录 JWT 解析出的交易身份授权。 */
    private record Authorization(long userId, String username, String token) {
    }
}
