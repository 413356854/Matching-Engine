package com.exchange.admin.service;

import com.exchange.admin.rpc.OrderQueryPort;
import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderSummary;
import com.exchange.common.market.OrderStatus;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.springframework.stereotype.Service;

/**
 * 后台实时当前委托查询：按交易对/用户查询 Order 服务内存中的当前（非终态）委托。
 *
 * <p>与 {@link AuditQueryService#orders(int, int)}（MySQL 审计表历史）相互独立，不改变
 * {@code GET /api/admin/orders} 的既有语义。</p>
 */
@Service
public class LiveOrderQueryService {

    private final AdminStores.SymbolStore symbolStore;
    private final OrderQueryPort orderQueryPort;

    public LiveOrderQueryService(
            AdminStores.SymbolStore symbolStore, OrderQueryPort orderQueryPort) {
        this.symbolStore = symbolStore;
        this.orderQueryPort = orderQueryPort;
    }

    public AdminDtos.PageResponse<AdminDtos.LiveOrderView> liveOrders(
            String symbol, Long userId, String status, int page, int size) {
        AdminUserService.validatePage(page, size);
        if (userId != null && userId < 1L) {
            throw new IllegalArgumentException("userId must be >= 1");
        }
        int symbolId = 0;
        String resolvedSymbol = null;
        if (symbol != null && !symbol.isBlank()) {
            String normalized = SymbolService.normalizeSymbol(symbol);
            AdminDtos.SymbolView view = symbolStore.findBySymbol(normalized)
                    .orElseThrow(() -> new IllegalArgumentException(
                            "unknown symbol: " + symbol));
            symbolId = (int) view.id();
            resolvedSymbol = view.symbol();
        }
        int statusMask = parseStatusMask(status);
        int offset;
        try {
            offset = Math.multiplyExact(page, size);
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("page too large: " + page);
        }
        OrderQueryResult result = orderQueryPort.query(new OrderQueryRequest(
                userId == null ? 0L : userId, symbolId, statusMask, offset, size));

        Map<Integer, String> symbolNames = new HashMap<>();
        if (symbolId > 0) {
            symbolNames.put(symbolId, resolvedSymbol);
        }
        List<AdminDtos.LiveOrderView> items = new ArrayList<>(result.orders().size());
        for (OrderSummary order : result.orders()) {
            String symbolName = symbolNames.computeIfAbsent(
                    order.symbolId(),
                    id -> symbolStore.findById(id)
                            .map(AdminDtos.SymbolView::symbol)
                            .orElse("SYMBOL-" + id));
            items.add(new AdminDtos.LiveOrderView(
                    order.orderId(),
                    order.userId(),
                    order.symbolId(),
                    symbolName,
                    order.side(),
                    order.price(),
                    order.quantity(),
                    order.filledQuantity(),
                    order.remainingQuantity(),
                    OrderStatus.of(order.status()).name(),
                    order.createdAtMicros()));
        }
        return new AdminDtos.PageResponse<>(items, page, size, result.total());
    }

    /** status 支持逗号分隔的状态名，{@code ACTIVE} 表示全部当前状态，{@code ALL}/空表示不过滤。 */
    static int parseStatusMask(String status) {
        if (status == null || status.isBlank()) {
            return 0;
        }
        int mask = 0;
        for (String raw : status.split(",")) {
            String token = raw.trim().toUpperCase(Locale.ROOT);
            if (token.isEmpty()) {
                continue;
            }
            if (token.equals("ALL")) {
                return 0;
            }
            if (token.equals("ACTIVE")) {
                mask |= 1 << OrderStatus.FREEZE_PENDING.code();
                mask |= 1 << OrderStatus.NEW.code();
                mask |= 1 << OrderStatus.PARTIALLY_FILLED.code();
                continue;
            }
            OrderStatus parsed;
            try {
                parsed = OrderStatus.valueOf(token);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("invalid status: " + token);
            }
            mask |= 1 << parsed.code();
        }
        return mask;
    }
}
