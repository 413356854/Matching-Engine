package com.me.kafka;

/** Kafka topic 名 → WAL / Aeron 消息头中使用的稳定非负 32 位 id。 */
public final class TopicIds {

    private TopicIds() {
    }

    public static int topicId(String topic) {
        return topic == null ? 0 : topic.hashCode() & 0x7FFF_FFFF;
    }
}
