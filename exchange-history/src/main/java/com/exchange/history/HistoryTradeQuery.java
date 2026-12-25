package com.exchange.history;

/**
 * 成交记录（{@code mf_trade} 表）查询条件。
 *
 * <p>两种调用范围对应 history 服务的两个 HTTP 接口：</p>
 * <ul>
 *   <li>{@link Scope#USER}：前端用户查询本人成交记录，{@code userId} 必填且必须 &gt; 0；</li>
 *   <li>{@link Scope#ADMIN}：后台查询成交记录，{@code userId} 可空（0 表示全部成交）。</li>
 * </ul>
 *
 * <p>{@code mf_trade} 本身不保存 userId，按用户过滤时通过
 * {@code taker_order_id/maker_order_id} 关联 {@code order_history} 的 {@code user_id}
 * 判断用户是吃单方还是挂单方（详见 {@link HistoryTradeQueryService}）。</p>
 */
public record HistoryTradeQuery(
        Scope scope,
        long userId,
        Long tradeId,
        Long orderId,
        String symbol,
        Long fromMicros,
        Long toMicros,
        int page,
        int size) {

    public enum Scope {
        /** 前端用户查询：强制限定 userId（吃单或挂单任一方）。 */
        USER,
        /** 后台查询：可查全部成交，也可按 userId 过滤。 */
        ADMIN
    }

    public static final int DEFAULT_PAGE_SIZE = 20;
    public static final int MAX_PAGE_SIZE = 200;

    public HistoryTradeQuery {
        if (scope == null) {
            throw new IllegalArgumentException("scope must not be null");
        }
        if (scope == Scope.USER && userId <= 0L) {
            throw new IllegalArgumentException("userId must be > 0 for user query");
        }
        if (userId < 0L) {
            throw new IllegalArgumentException("userId must be >= 0");
        }
        if (tradeId != null && tradeId < 1L) {
            throw new IllegalArgumentException("tradeId must be >= 1");
        }
        if (orderId != null && orderId < 1L) {
            throw new IllegalArgumentException("orderId must be >= 1");
        }
        symbol = symbol == null || symbol.isBlank() ? null : symbol.trim();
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
}
