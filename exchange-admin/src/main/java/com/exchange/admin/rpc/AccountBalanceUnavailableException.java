package com.exchange.admin.rpc;

/** 账户服务余额查询不可用（未启动、超时或响应异常）。 */
public class AccountBalanceUnavailableException extends RuntimeException {

    public AccountBalanceUnavailableException(String message) {
        super(message);
    }

    public AccountBalanceUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
