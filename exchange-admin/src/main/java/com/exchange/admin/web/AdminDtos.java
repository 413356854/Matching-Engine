package com.exchange.admin.web;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;

/** Admin REST request/response DTOs. */
public final class AdminDtos {

    private AdminDtos() {
    }

    public record CreateUserRequest(
            @NotBlank @Size(max = 64) String username,
            @NotBlank @Size(min = 8, max = 72) String password,
            @Size(max = 128) String displayName) {
    }

    /** 登录请求：sys_user 用户名 + 明文密码（服务端 BCrypt 比对）。 */
    public record LoginRequest(
            @NotBlank @Size(max = 64) String username,
            @NotBlank @Size(max = 72) String password) {
    }

    /** 登录响应：JWT 及用户展示信息。expiresIn 为 token 有效期（秒）。 */
    public record LoginResponse(
            String token,
            String tokenType,
            long expiresIn,
            long userId,
            String username,
            String displayName) {
    }

    /** 当前登录用户（GET /api/auth/me）。 */
    public record MeResponse(long userId, String username, String displayName) {
    }

    public record UserView(long id, String username, String displayName, int status) {
    }

    /** 重置密码请求：新密码（BCrypt 重新哈希后写入 sys_user.password_hash）。 */
    public record ResetPasswordRequest(
            @NotBlank @Size(min = 8, max = 72) String password) {
    }

    public record PageResponse<T>(List<T> items, int page, int size, long total) {
    }

    /** 币种选项（来自 exchange_currency：id 即币种账户 accountId，0=BTC、1=USDT、2=ETH）。 */
    public record CurrencyView(
            int id,
            String code,
            String name,
            int scale,
            int rawScale,
            int status,
            int sortOrder) {
    }

    /**
     * 用户账户列表项：用户信息（sys_user）+ 指定币种的实时余额（账户服务）。
     * 账户服务不可用时 available/frozen/total 为 null。
     */
    public record UserAccountView(
            long userId,
            String username,
            String displayName,
            int status,
            int currencyId,
            String currencyCode,
            String currencyName,
            Long available,
            Long frozen,
            Long total) {
    }

    /**
     * 用户账户分页返回：用户列表 + 所选币种 + 余额数据源状态。
     * balancesAvailable=false 时 balancesError 说明账户服务不可达原因。
     */
    public record UserAccountPageResponse(
            List<UserAccountView> items,
            int page,
            int size,
            long total,
            int currencyId,
            String currencyCode,
            String currencyName,
            boolean balancesAvailable,
            String balancesError) {
    }

    /** 充值类型：管理后台为用户入金的系统充值（页面展示为「系统充值」）。 */
    public static final String DEPOSIT_TYPE_SYSTEM_RECHARGE = "SYSTEM_RECHARGE";

    /** 充值请求：币种账户 accountId（0=BTC、1=USDT、2=ETH）+ 金额（最小单位整数）。 */
    public record CreateDepositRequest(
            @NotNull @Min(0) Integer accountId,
            @Min(1) long amount,
            @Size(max = 64) String requestId) {
    }

    public record DepositView(
            long depositId,
            long userId,
            int accountId,
            String depositType,
            long amount,
            String status,
            Long availableAfter,
            String requestId,
            String createdAt) {
    }

    public record CreateApiKeyRequest(
            @Min(1) long userId,
            @Size(max = 64) String label,
            @Size(max = 1024) String permissions) {
    }

    public record ApiKeyView(
            long id, long userId, String keyPrefix, String label, String permissions, int status) {
    }

    public record ApiKeyCreated(long id, String keyPrefix, String plaintextKey, String label) {
    }

    public record CreateSymbolRequest(
            @NotBlank @Size(max = 32) String symbol,
            @NotBlank @Size(max = 16) String baseAsset,
            @NotBlank @Size(max = 16) String quoteAsset,
            @Min(0) int priceScale,
            @Min(0) int qtyScale,
            @Min(1) long tickSize,
            @Min(1) long lotSize) {
    }

    public record SymbolView(
            long id,
            String symbol,
            String baseAsset,
            String quoteAsset,
            int priceScale,
            int qtyScale,
            long tickSize,
            long lotSize,
            int status) {
    }

    public record OrderAuditView(
            long orderId,
            String clientOrderId,
            long userId,
            String symbol,
            int side,
            long price,
            long quantity,
            long filledQuantity,
            String status,
            String rejectReason) {
    }

    /** 实时当前委托列表项（Order 服务内存索引查询结果）。 */
    public record LiveOrderView(
            long orderId,
            long userId,
            int symbolId,
            String symbol,
            int side,
            long price,
            long quantity,
            long filledQuantity,
            long remainingQuantity,
            String status,
            long createdAtMicros) {
    }

    /** 历史委托列表项（QuestDB {@code order_history} 表，经 history 服务查询）。 */
    public record HistoryOrderView(
            long orderId,
            long userId,
            String symbol,
            String side,
            String status,
            long price,
            long quantity,
            long filledQuantity,
            long remainingQuantity,
            long createdAtMicros,
            long updatedAtMicros) {
    }

    /** 撮合成交列表项（QuestDB {@code mf_trade} 表，经 history 服务查询）。 */
    public record HistoryTradeView(
            long tradeId,
            String symbol,
            String takerSide,
            long price,
            long quantity,
            long amount,
            long takerOrderId,
            long makerOrderId,
            long executedAtMicros,
            String role,
            String userSide,
            Long userOrderId) {
    }

    /** 账户资金流水列表项（QuestDB {@code mf_funds_flow} 表，经 history 服务查询）。 */
    public record HistoryFundsFlowView(
            long eventId,
            long userId,
            String account,
            String op,
            long orderId,
            long tradeId,
            long amount,
            long availableAfter,
            long frozenAfter,
            long occurredAtMicros) {
    }

    public record TradeAuditView(
            long tradeId,
            String symbol,
            long price,
            long quantity,
            long takerOrderId,
            long makerOrderId,
            int takerSide) {
    }

    public record AuditLogView(
            long id, String actor, String action, String target, String detail, String createdAt) {
    }

    public record ShadowStatusView(
            String status,
            long appliedSequence,
            long sourceSequence,
            long lag,
            long mismatchCount,
            String updatedAt) {
    }

    /**
     * 单个队列指标记录（来源为各服务 {@code /queues} 的 {@code size} 字段，映射为
     * {@code records}）；三条水位线指标同样以此字段返回当前读数，允许为负。
     */
    public record QueueRecordView(
            String name,
            long records,
            int capacity,
            double utilization) {
    }

    /** 一个服务（wal/gateway/order/account）的队列记录数快照。 */
    public record QueueSourceView(
            String service,
            String url,
            boolean reachable,
            String error,
            List<QueueRecordView> queues) {
    }

    /** admin 聚合查询各服务新排布 Aeron 队列记录数的返回体。 */
    public record QueueMonitorView(
            boolean enabled,
            String timestamp,
            List<QueueSourceView> sources) {
    }
}
