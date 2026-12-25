package com.exchange.common.api;

/**
 * 当前委托查询条件。
 *
 * @param userId     用户过滤（0 表示不过滤；前端用户接口应使用已鉴权用户）
 * @param symbolId   交易对过滤（0 表示不过滤）
 * @param statusMask 状态位掩码（{@code 1 << status}，0 表示不过滤）
 * @param offset     跳过条数（从 0 开始，结果按 orderId 倒序）
 * @param limit      返回条数（1..{@link #MAX_LIMIT}）
 */
public record OrderQueryRequest(
        long userId,
        int symbolId,
        int statusMask,
        int offset,
        int limit) {

    /** 单次查询允许返回的最大条数，避免响应帧过大。 */
    public static final int MAX_LIMIT = 200;

    public OrderQueryRequest {
        if (userId < 0L) {
            throw new IllegalArgumentException("userId must be >= 0");
        }
        if (symbolId < 0) {
            throw new IllegalArgumentException("symbolId must be >= 0");
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new IllegalArgumentException("limit must be in [1, " + MAX_LIMIT + "]");
        }
    }
}
