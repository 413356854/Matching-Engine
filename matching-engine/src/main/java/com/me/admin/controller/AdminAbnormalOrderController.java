package com.me.admin.controller;

import com.me.admin.service.OrderAbnormalQueryService;
import com.me.admin.vo.AdminAbnormalOrderQueryView;
import com.me.admin.vo.AdminAbnormalOrderView;
import java.util.List;
import java.util.Locale;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * 管理端异常订单接口。
 *
 * <p>{@code GET /api/v1/admin/abnormal-orders} 查询 QuestDB {@code ord_abnormal} 中
 * Kafka 异步投递失败的下单命令，按失败时间倒序。筛选参数均可选：{@code userId}、
 * {@code symbol}；{@code limit} 缺省 100、上限 1000。
 *
 * <p>表不做去重：同一 orderId 可能因重复回调出现多条记录。这是演示用的管理接口，
 * 没有鉴权，部署到公网前必须加权限控制。
 */
@RestController
@RequestMapping("/api/v1/admin/abnormal-orders")
public class AdminAbnormalOrderController {

    private static final Logger log =
            LoggerFactory.getLogger(AdminAbnormalOrderController.class);

    private static final int MAX_SYMBOL_LENGTH = 32;

    private final OrderAbnormalQueryService queryService;

    public AdminAbnormalOrderController(OrderAbnormalQueryService queryService) {
        this.queryService = queryService;
    }

    @GetMapping
    public ResponseEntity<AdminAbnormalOrderQueryView> list(
            @RequestParam(name = "userId", required = false) Long userId,
            @RequestParam(name = "symbol", required = false) String symbol,
            @RequestParam(name = "limit", defaultValue = "100") int limit) {
        String normalizedSymbol = normalizeUpper(symbol);

        if (userId != null && userId <= 0) {
            return badRequest(userId, normalizedSymbol, "USER_ID_INVALID");
        }
        if (normalizedSymbol != null
                && (normalizedSymbol.length() > MAX_SYMBOL_LENGTH
                || !normalizedSymbol.matches("[A-Z0-9-]+"))) {
            return badRequest(userId, normalizedSymbol, "SYMBOL_INVALID");
        }
        if (limit <= 0) {
            return badRequest(userId, normalizedSymbol, "LIMIT_INVALID");
        }

        try {
            List<AdminAbnormalOrderView> orders = queryService
                    .list(userId, normalizedSymbol, limit)
                    .stream()
                    .map(AdminAbnormalOrderView::from)
                    .toList();
            return ResponseEntity.ok(AdminAbnormalOrderQueryView.success(
                    userId, normalizedSymbol, orders));
        } catch (DataAccessException e) {
            log.error("admin abnormal order query failed: userId={}, symbol={}",
                    userId, normalizedSymbol, e);
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(AdminAbnormalOrderQueryView.rejected(
                            userId, normalizedSymbol, "QUERY_FAILED"));
        }
    }

    private static String normalizeUpper(String value) {
        if (value == null) {
            return null;
        }
        String normalized = value.strip().toUpperCase(Locale.ROOT);
        return normalized.isEmpty() ? null : normalized;
    }

    private static ResponseEntity<AdminAbnormalOrderQueryView> badRequest(
            Long userId, String symbol, String reason) {
        return ResponseEntity.badRequest()
                .body(AdminAbnormalOrderQueryView.rejected(userId, symbol, reason));
    }
}
