package com.exchange.history;

/** 历史库访问异常（建表、查询、协议错误）。 */
public class QuestDbException extends RuntimeException {

    public QuestDbException(String message) {
        super(message);
    }

    public QuestDbException(String message, Throwable cause) {
        super(message, cause);
    }
}
