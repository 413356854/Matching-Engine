package com.exchange.admin.rpc;

/** 历史查询服务（history 服务 / QuestDB）不可达、超时、关闭或响应异常（REST 层映射为 503）。 */
public class HistoryQueryUnavailableException extends RuntimeException {

    public HistoryQueryUnavailableException(String message) {
        super(message);
    }

    public HistoryQueryUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
