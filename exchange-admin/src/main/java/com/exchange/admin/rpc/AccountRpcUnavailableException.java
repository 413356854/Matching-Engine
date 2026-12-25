package com.exchange.admin.rpc;

/** 账户服务不可达 / 充值通道关闭时抛出（REST 层映射为 503）。 */
public class AccountRpcUnavailableException extends RuntimeException {

    public AccountRpcUnavailableException(String message) {
        super(message);
    }

    public AccountRpcUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
