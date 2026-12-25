package com.exchange.admin.rpc;

/** 委托查询服务不可达 / 查询通道关闭 / 响应超时时抛出（REST 层映射为 503）。 */
public class OrderQueryUnavailableException extends RuntimeException {

    public OrderQueryUnavailableException(String message) {
        super(message);
    }

    public OrderQueryUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
