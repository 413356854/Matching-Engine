package com.exchange.common.api;

import java.util.Locale;

/**
 * WAL consumed 进度查询的模型维度。
 *
 * <p>Order Slot 与 Account Slot 是两套独立的序列号空间，调用方必须同时指定模型与 Slot。
 * {@link #apiName()} 是外部查询使用的稳定名称；{@link #parse(String)} 兼容较短的
 * {@code order}/{@code account} 写法。</p>
 */
public enum WalConsumedModel {
    ORDER_SLOT((byte) 1, "orderSlot"),
    ACCOUNT_SLOT((byte) 2, "accountSlot");

    private final byte code;
    private final String apiName;

    WalConsumedModel(byte code, String apiName) {
        this.code = code;
        this.apiName = apiName;
    }

    /** 二进制协议中的模型编码。 */
    public byte code() {
        return code;
    }

    /** HTTP/JSON 与日志使用的模型名称。 */
    public String apiName() {
        return apiName;
    }

    public static WalConsumedModel of(byte code) {
        for (WalConsumedModel model : values()) {
            if (model.code == code) {
                return model;
            }
        }
        throw new IllegalArgumentException("unknown WAL consumed model code: " + code);
    }

    /** 解析查询参数：大小写不敏感，支持 order/orderSlot 与 account/accountSlot。 */
    public static WalConsumedModel parse(String value) {
        if (value == null) {
            throw new IllegalArgumentException("model must not be null");
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT)
                .replace("-", "")
                .replace("_", "");
        return switch (normalized) {
            case "order", "orderslot" -> ORDER_SLOT;
            case "account", "accountslot" -> ACCOUNT_SLOT;
            default -> throw new IllegalArgumentException(
                    "unsupported WAL consumed model: " + value
                            + " (expected orderSlot or accountSlot)");
        };
    }
}
