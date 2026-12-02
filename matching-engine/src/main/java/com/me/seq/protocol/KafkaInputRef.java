package com.me.seq.protocol;

/** Kafka 原始记录。 */
public record KafkaInputRef(int topicId, int partition, long offset) implements InputRef {

    public KafkaInputRef {
        if (topicId < 0 || partition < 0 || offset < 0) {
            throw new IllegalArgumentException("invalid kafka inputRef: topic=" + topicId
                    + ", partition=" + partition + ", offset=" + offset);
        }
    }

    @Override
    public int kind() {
        return 1;
    }
}
