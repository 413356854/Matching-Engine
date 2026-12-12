package com.exchange.admin.web;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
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

    public record UserView(long id, String username, String displayName, int status) {
    }

    public record PageResponse<T>(List<T> items, int page, int size, long total) {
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
            long accountId,
            String symbol,
            int side,
            long price,
            long quantity,
            long filledQuantity,
            String status,
            String rejectReason) {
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
}