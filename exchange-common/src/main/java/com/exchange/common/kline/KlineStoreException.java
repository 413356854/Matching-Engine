package com.exchange.common.kline;

/** K 线存储（QuestDB）不可用或读写失败。HTTP 层映射为 503，刷新线程据此保留待写数据重试。 */
public class KlineStoreException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public KlineStoreException(String message) {
        super(message);
    }

    public KlineStoreException(String message, Throwable cause) {
        super(message, cause);
    }
}
