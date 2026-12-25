package com.exchange.admin.trade;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 币币交易页兼容接口（被前端 Vite 代理到 admin 8081）。
 *
 * <ul>
 *   <li>{@code POST /api/trade/orders}：TCP Gateway 下单（LIMIT）；</li>
 *   <li>{@code POST /api/trade/orders/cancel}：TCP Gateway 撤单；</li>
 *   <li>{@code POST /api/trade/recharges}：模拟充值（展示金额 → 账本最小单位 → Account RPC）。</li>
 * </ul>
 *
 * <p>业务校验失败按源前端约定返回 200 + {@code success=false, reason=...}；
 * Gateway 不可达/协议异常由 {@link TradeGatewayUnavailableException} 映射为 503。</p>
 */
@RestController
@RequestMapping("/api/trade")
public class TradeCompatController {

    private final TradeCompatService service;

    public TradeCompatController(TradeCompatService service) {
        this.service = service;
    }

    @PostMapping("/orders")
    public ResponseEntity<TradeDtos.PlaceOrderResponse> placeOrder(
            @RequestBody TradeDtos.PlaceOrderRequest request) {
        return ResponseEntity.ok(service.placeOrder(request));
    }

    @PostMapping("/orders/cancel")
    public ResponseEntity<TradeDtos.CancelOrderResponse> cancelOrder(
            @RequestBody TradeDtos.CancelOrderRequest request) {
        return ResponseEntity.ok(service.cancelOrder(request));
    }

    @PostMapping("/recharges")
    public ResponseEntity<TradeDtos.RechargeResponse> recharge(
            @RequestBody TradeDtos.RechargeRequest request) {
        return ResponseEntity.ok(service.recharge(request));
    }
}
