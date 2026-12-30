package com.exchange.admin.trade;

import com.exchange.admin.rpc.AccountRpcPort;
import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import com.exchange.common.market.OrderType;
import com.exchange.common.market.Side;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.springframework.stereotype.Service;

/**
 * 交易页兼容服务：
 * <ul>
 *   <li>下单 / 撤单：经 {@link GatewayOrderClient} 走 Gateway TCP（9090，SBE 帧）；</li>
 *   <li>模拟充值：按本项目账本口径把展示金额换算为最小单位，经 Aeron RPC 入账到 Account 服务
 *       （不要求 sys_user 已存在，方便演示用户 101/202/303 与任意模拟用户使用）。</li>
 * </ul>
 */
@Service
public class TradeCompatService {

    private static final int MAX_REQUEST_ID_LENGTH = 128;
    private static final int SYMBOL_LIST_LIMIT = 200;

    private final MarketCatalog market;
    private final AdminStores.SymbolStore symbolStore;
    private final GatewayOrderClient gateway;
    private final AccountRpcPort accountRpc;

    public TradeCompatService(
            MarketCatalog market,
            AdminStores.SymbolStore symbolStore,
            GatewayOrderClient gateway,
            AccountRpcPort accountRpc) {
        this.market = market;
        this.symbolStore = symbolStore;
        this.gateway = gateway;
        this.accountRpc = accountRpc;
    }

    public TradeDtos.PlaceOrderResponse placeOrder(TradeDtos.PlaceOrderRequest request) {
        if (request == null) {
            return placeRejected(null, null, "REQUEST_REQUIRED");
        }
        String requestId = normalizeRequestId(request.requestId());
        String symbol = MarketCatalog.normalizeSymbol(request.symbol());
        if (requestId == null) {
            return placeRejected(null, symbol, "REQUEST_ID_INVALID");
        }
        if (request.userId() == null || request.userId() <= 0L) {
            return placeRejected(requestId, symbol, "USER_ID_INVALID");
        }
        if (symbol.isEmpty()) {
            return placeRejected(requestId, symbol, "SYMBOL_REQUIRED");
        }
        int symbolId = market.symbolId(symbol);
        if (symbolId <= 0) {
            return placeRejected(requestId, symbol, "SYMBOL_NOT_FOUND");
        }
        if (request.side() == null || request.side().isBlank()) {
            return placeRejected(requestId, symbol, "SIDE_REQUIRED");
        }
        byte side;
        String sideText = request.side().trim().toUpperCase(Locale.ROOT);
        if ("BUY".equals(sideText)) {
            side = Side.BUY.code();
        } else if ("SELL".equals(sideText)) {
            side = Side.SELL.code();
        } else {
            return placeRejected(requestId, symbol, "INVALID_ORDER");
        }
        String type = request.type() == null || request.type().isBlank()
                ? "LIMIT"
                : request.type().trim().toUpperCase(Locale.ROOT);
        byte orderType;
        if ("LIMIT".equals(type)) {
            orderType = OrderType.LIMIT.code();
        } else if ("MARKET".equals(type)) {
            orderType = OrderType.MARKET.code();
        } else {
            return placeRejected(requestId, symbol, "ORDER_TYPE_UNSUPPORTED");
        }
        long price = request.price() == null ? 0L : request.price();
        long quantity = request.quantity() == null ? 0L : request.quantity();
        long amount = request.amount() == null ? 0L : request.amount();
        if (quantity <= 0L) {
            return placeRejected(requestId, symbol, "QUANTITY_INVALID");
        }
        if (orderType == OrderType.LIMIT.code()) {
            if (price <= 0L) {
                return placeRejected(requestId, symbol, "PRICE_REQUIRED_FOR_LIMIT");
            }
            if (amount != 0L) {
                return placeRejected(requestId, symbol, "AMOUNT_NOT_ALLOWED");
            }
            try {
                Math.multiplyExact(price, quantity);
            } catch (ArithmeticException e) {
                return placeRejected(requestId, symbol, "AMOUNT_OVERFLOW");
            }
        } else {
            if (price != 0L) {
                return placeRejected(requestId, symbol, "PRICE_NOT_ALLOWED_FOR_MARKET");
            }
            if (side == Side.BUY.code()) {
                if (amount <= 0L) {
                    return placeRejected(requestId, symbol, "AMOUNT_REQUIRED_FOR_MARKET_BUY");
                }
            } else if (amount != 0L) {
                return placeRejected(requestId, symbol, "AMOUNT_NOT_ALLOWED");
            }
        }
        GatewayOrderClient.Ack ack = gateway.submitOrder(
                request.userId(), symbolId, side, orderType, price, quantity, amount, requestId);
        if (ack.accepted()) {
            // Gateway 不再返回系统 orderId（由 WAL 分配后经委托通知下发）；
            // 同步响应回传用户 clientOrderId（即请求 requestId）用于对标。
            Long orderId = ack.orderId() > 0L ? ack.orderId() : null;
            String clientOrderId = ack.clientOrderId() == null || ack.clientOrderId().isEmpty()
                    ? requestId : ack.clientOrderId();
            return new TradeDtos.PlaceOrderResponse(
                    true, null, clientOrderId, orderId, symbol);
        }
        Long orderId = ack.orderId() > 0L ? ack.orderId() : null;
        return new TradeDtos.PlaceOrderResponse(
                false, ack.reason() == null ? "ORDER_REJECTED" : ack.reason(),
                requestId, orderId, symbol);
    }

    public TradeDtos.CancelOrderResponse cancelOrder(TradeDtos.CancelOrderRequest request) {
        if (request == null) {
            return cancelRejected(null, null, null, "REQUEST_REQUIRED");
        }
        String requestId = normalizeRequestId(request.requestId());
        String symbol = MarketCatalog.normalizeSymbol(request.symbol());
        if (requestId == null) {
            return cancelRejected(null, symbol, request.orderId(), "REQUEST_ID_INVALID");
        }
        if (request.userId() == null || request.userId() <= 0L) {
            return cancelRejected(requestId, symbol, request.orderId(), "USER_ID_INVALID");
        }
        if (request.orderId() == null || request.orderId() <= 0L) {
            return cancelRejected(requestId, symbol, request.orderId(), "ORDER_ID_REQUIRED");
        }
        if (symbol.isEmpty()) {
            return cancelRejected(requestId, symbol, request.orderId(), "SYMBOL_REQUIRED");
        }
        int symbolId = market.symbolId(symbol);
        if (symbolId <= 0) {
            return cancelRejected(requestId, symbol, request.orderId(), "SYMBOL_NOT_FOUND");
        }
        GatewayOrderClient.Ack ack = gateway.cancelOrder(
                request.orderId(), request.userId(), symbolId, requestId);
        if (ack.accepted()) {
            long orderId = ack.orderId() > 0L ? ack.orderId() : request.orderId();
            return new TradeDtos.CancelOrderResponse(
                    true, null, requestId, orderId, symbol);
        }
        return new TradeDtos.CancelOrderResponse(
                false, ack.reason() == null ? "CANCEL_REJECTED" : ack.reason(),
                requestId, request.orderId(), symbol);
    }

    public TradeDtos.RechargeResponse recharge(TradeDtos.RechargeRequest request) {
        if (request == null) {
            return rechargeRejected(null, null, null, "REQUEST_REQUIRED");
        }
        String requestId = UUID.randomUUID().toString();
        if (request.userId() == null || request.userId() <= 0L) {
            return rechargeRejected(requestId, request.userId(), request.currency(), "USER_ID_INVALID");
        }
        String currency = request.currency() == null
                ? "" : request.currency().trim().toUpperCase(Locale.ROOT);
        if (currency.isEmpty()) {
            return rechargeRejected(requestId, request.userId(), currency, "CURRENCY_REQUIRED");
        }
        int accountId = market.accountId(currency);
        if (accountId < 0) {
            return rechargeRejected(requestId, request.userId(), currency, "CURRENCY_NOT_FOUND");
        }
        long displayAmount = request.amount() == null ? 0L : request.amount();
        if (displayAmount <= 0L) {
            return rechargeRejected(requestId, request.userId(), currency, "AMOUNT_INVALID");
        }
        int scale = currencyRawScale(currency);
        long ledgerAmount;
        try {
            long factor = pow10(scale);
            ledgerAmount = Math.multiplyExact(displayAmount, factor);
        } catch (ArithmeticException e) {
            return rechargeRejected(requestId, request.userId(), currency, "AMOUNT_OVERFLOW");
        }
        AccountRpcPort.DepositAck ack =
                accountRpc.deposit(request.userId(), accountId, ledgerAmount);
        if (ack.result() != AccountRpcPort.RESULT_OK || ack.accountId() != accountId) {
            return rechargeRejected(requestId, request.userId(), currency, "RECHARGE_REJECTED");
        }
        return new TradeDtos.RechargeResponse(
                true, null, requestId, request.userId(), currency,
                ledgerAmount, displayAmount, scale);
    }

    /**
     * 币种在 Matching Flash 账本中的最小单位换算位数：
     * 基础币 = 交易对 quantityScale；计价币 = priceScale + quantityScale
     * （Order 以 {@code price * quantity} 原值冻结/结算，不额外做精度换算）。
     */
    int currencyRawScale(String currency) {
        List<AdminDtos.SymbolView> symbols = symbolStore.listSymbols(0, SYMBOL_LIST_LIMIT);
        Integer derived = null;
        for (AdminDtos.SymbolView symbol : symbols) {
            if (symbol.baseAsset().equalsIgnoreCase(currency)) {
                derived = max(derived, symbol.qtyScale());
            }
            if (symbol.quoteAsset().equalsIgnoreCase(currency)) {
                derived = max(derived, symbol.priceScale() + symbol.qtyScale());
            }
        }
        if (derived != null) {
            return derived;
        }
        return switch (currency) {
            case "BTC", "ETH" -> 8;
            default -> 8;
        };
    }

    private static int max(Integer current, int candidate) {
        return current == null ? candidate : Math.max(current, candidate);
    }

    private static long pow10(int scale) {
        if (scale < 0 || scale > 18) {
            throw new ArithmeticException("scale out of range: " + scale);
        }
        long value = 1L;
        for (int i = 0; i < scale; i++) {
            value = Math.multiplyExact(value, 10L);
        }
        return value;
    }

    private static String normalizeRequestId(String raw) {
        if (raw == null || raw.isBlank()) {
            return UUID.randomUUID().toString();
        }
        String trimmed = raw.trim();
        if (trimmed.length() > MAX_REQUEST_ID_LENGTH) {
            return null;
        }
        return trimmed;
    }

    private static TradeDtos.PlaceOrderResponse placeRejected(
            String requestId, String symbol, String reason) {
        return new TradeDtos.PlaceOrderResponse(false, reason, requestId, null, symbol);
    }

    private static TradeDtos.CancelOrderResponse cancelRejected(
            String requestId, String symbol, Long orderId, String reason) {
        return new TradeDtos.CancelOrderResponse(false, reason, requestId, orderId, symbol);
    }

    private static TradeDtos.RechargeResponse rechargeRejected(
            String requestId, Long userId, String currency, String reason) {
        return new TradeDtos.RechargeResponse(
                false, reason, requestId, userId, currency, null, null, null);
    }
}
