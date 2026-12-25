package com.exchange.history;

/** Kafka 历史事件发送出口；抽象出来便于 KafkaHistorySink 单元测试。 */
interface HistoryTransport extends AutoCloseable {

    void send(String topic, String key, byte[] payload, SendCallback callback);

    void flush();

    @Override
    void close();

    @FunctionalInterface
    interface SendCallback {
        void onComplete(Throwable error);
    }
}
