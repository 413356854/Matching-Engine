package com.exchange.admin.bot.controller;

import com.exchange.admin.bot.config.BotProperties;
import com.exchange.admin.bot.service.BinanceMarketClient;
import com.exchange.admin.bot.service.BinanceMarketClient.Quote;
import com.exchange.admin.bot.service.BotTradingService;
import com.exchange.admin.bot.service.BotTradingService.EnableResult;
import com.exchange.admin.bot.vo.BotQuoteView;
import com.exchange.admin.bot.vo.BotStatusView;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 机器人模拟模块接口。
 *
 * <p>{@code GET /api/v1/bot/status} 查询模块状态、币安行情快照与下单统计；
 * {@code POST /api/v1/bot/enable} 需要传入登录后的 JWT（请求体
 * {@code {"token":"..."}}，缺省时回退读取 {@code Authorization: Bearer} 头），
 * 校验 Token 身份并调用币安测试接口通过后才开启自动交易，自动交易以 Token 中的用户
 * 身份下单；{@code POST /api/v1/bot/disable} 停止下单并断开行情连接。</p>
 *
 * <p>开启失败时仍返回完整状态，前端据 {@code reason} 提示。缺少 Token 或 Token
 * 无效 / 过期返回 {@code 401 TOKEN_REQUIRED / INVALID_TOKEN}；币安不可达返回
 * {@code 503 BINANCE_UNREACHABLE}，提示需要配置可访问币安的网络（代理）。</p>
 */
@RestController
@RequestMapping("/api/v1/bot")
public class BotController {

    private final BotProperties properties;
    private final BinanceMarketClient marketClient;
    private final BotTradingService tradingService;

    public BotController(BotProperties properties,
                         BinanceMarketClient marketClient,
                         BotTradingService tradingService) {
        this.properties = properties;
        this.marketClient = marketClient;
        this.tradingService = tradingService;
    }

    @GetMapping("/status")
    public BotStatusView status() {
        return view(true, null, null);
    }

    /**
     * 开启自动交易请求体：{@code {"token":"<登录 JWT>"}}。
     * Token 缺省时回退读取 {@code Authorization: Bearer <token>} 请求头。
     */
    public record EnableRequest(String token) {
    }

    @PostMapping("/enable")
    public ResponseEntity<BotStatusView> enable(
            @RequestBody(required = false) EnableRequest request,
            @RequestHeader(value = "Authorization", required = false) String authorization) {
        String token = resolveToken(request, authorization);
        EnableResult result = tradingService.enable(token);
        BotStatusView view = view(result.success(), result.reason(), result.message());
        if (result.success()) {
            return ResponseEntity.ok(view);
        }
        HttpStatus status = switch (result.reason()) {
            case "TOKEN_REQUIRED", "INVALID_TOKEN" -> HttpStatus.UNAUTHORIZED;
            case "BINANCE_UNREACHABLE" -> HttpStatus.SERVICE_UNAVAILABLE;
            case "SYMBOL_NOT_TRADING" -> HttpStatus.CONFLICT;
            default -> HttpStatus.BAD_REQUEST;
        };
        return ResponseEntity.status(status).body(view);
    }

    @PostMapping("/disable")
    public BotStatusView disable() {
        tradingService.disable();
        return view(true, null, "自动交易已关闭");
    }

    private static String resolveToken(EnableRequest request, String authorization) {
        if (request != null && request.token() != null && !request.token().isBlank()) {
            return request.token().strip();
        }
        if (authorization != null && authorization.startsWith("Bearer ")) {
            String token = authorization.substring("Bearer ".length()).strip();
            return token.isEmpty() ? null : token;
        }
        return null;
    }

    private BotStatusView view(boolean success, String reason, String message) {
        List<BotQuoteView> quotes = new ArrayList<>();
        Map<String, Quote> latest = marketClient.quotes();
        for (String symbol : properties.symbols()) {
            Quote quote = latest.get(symbol);
            if (quote != null) {
                quotes.add(new BotQuoteView(
                        symbol,
                        quote.price().toPlainString(),
                        quote.receivedAt().toString()));
            }
        }
        Instant lastOrderAt = tradingService.lastOrderAt();
        return new BotStatusView(
                success,
                reason,
                message,
                properties.enabled(),
                tradingService.trading(),
                tradingService.authorizedUserId(),
                properties.symbols(),
                properties.orderIntervalMs(),
                marketClient.connected(),
                marketClient.proxyDescription(),
                List.copyOf(quotes),
                tradingService.ordersPlaced(),
                tradingService.ordersRejected(),
                lastOrderAt == null ? null : lastOrderAt.toString(),
                tradingService.lastError(),
                marketClient.lastError());
    }
}
