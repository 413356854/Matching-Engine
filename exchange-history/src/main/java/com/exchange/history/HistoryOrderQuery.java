package com.exchange.history;

import com.exchange.common.market.OrderStatus;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * 历史委托（{@code order_history} 表）查询条件。
 *
 * <p>两种调用范围对应 history 服务的两个 HTTP 接口：</p>
 * <ul>
 *   <li>{@link Scope#USER}：前端用户查询本人历史委托，{@code userId} 必填且必须 &gt; 0；</li>
 *   <li>{@link Scope#ADMIN}：后台查询历史委托，{@code userId} 可空（0 表示查全部用户）。</li>
 * </ul>
 *
 * <p>所有过滤条件按 AND 组合；{@code orderId}、{@code symbol}、{@code statuses}、
 * {@code fromMicros}/{@code toMicros} 为空表示不过滤。时间范围按委托创建时间
 * {@code created_at} 过滤，边界为闭区间（微秒）。结果按终态时间 {@code updated_at}
 * 倒序、{@code order_id} 倒序返回。</p>
 */
public record HistoryOrderQuery(
        Scope scope,
        long userId,
        Long orderId,
        String symbol,
        List<String> statuses,
        Long fromMicros,
        Long toMicros,
        int page,
        int size) {

    public enum Scope {
        /** 前端用户查询：强制限定 userId。 */
        USER,
        /** 后台查询：可查任意用户或全市场。 */
        ADMIN
    }

    public static final int DEFAULT_PAGE_SIZE = 20;
    public static final int MAX_PAGE_SIZE = 200;

    public HistoryOrderQuery {
        if (scope == null) {
            throw new IllegalArgumentException("scope must not be null");
        }
        if (scope == Scope.USER && userId <= 0L) {
            throw new IllegalArgumentException("userId must be > 0 for user query");
        }
        if (userId < 0L) {
            throw new IllegalArgumentException("userId must be >= 0");
        }
        if (orderId != null && orderId < 1L) {
            throw new IllegalArgumentException("orderId must be >= 1");
        }
        symbol = symbol == null || symbol.isBlank() ? null : symbol.trim();
        statuses = normalizeStatuses(statuses);
        if (fromMicros != null && fromMicros < 0L) {
            throw new IllegalArgumentException("from must be >= 0");
        }
        if (toMicros != null && toMicros < 0L) {
            throw new IllegalArgumentException("to must be >= 0");
        }
        if (fromMicros != null && toMicros != null && fromMicros > toMicros) {
            throw new IllegalArgumentException("from must be <= to");
        }
        if (page < 0 || size < 1 || size > MAX_PAGE_SIZE) {
            throw new IllegalArgumentException(
                    "page must be >=0 and size in 1.." + MAX_PAGE_SIZE);
        }
    }

    /**
     * 解析状态过滤：支持逗号分隔的 {@link OrderStatus} 名称（大小写不敏感）；
     * 空或包含 {@code ALL} 表示不过滤。
     */
    private static List<String> normalizeStatuses(List<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        List<String> result = new ArrayList<>();
        for (String entry : raw) {
            if (entry == null) {
                continue;
            }
            for (String part : entry.split(",")) {
                String token = part.trim().toUpperCase(Locale.ROOT);
                if (token.isEmpty()) {
                    continue;
                }
                if (token.equals("ALL")) {
                    return List.of();
                }
                try {
                    OrderStatus.valueOf(token);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("invalid status: " + token);
                }
                if (!result.contains(token)) {
                    result.add(token);
                }
            }
        }
        return List.copyOf(result);
    }
}
