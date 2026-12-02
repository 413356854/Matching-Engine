package com.me.seq.protocol;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/** 一条 Kafka record；value 里每个业务元素带 (module, opSeq, outputIndex)。 */
public record KafkaWalOutput(int topicId, int partition, int recordIndex,
                             List<WalOutputHeader> headers, byte[] key, byte[] value)
        implements WalOutput {

    public KafkaWalOutput {
        if (topicId < 0 || partition < 0 || recordIndex < 0) {
            throw new IllegalArgumentException("invalid kafka output: topic=" + topicId
                    + ", partition=" + partition + ", recordIndex=" + recordIndex);
        }
        headers = headers == null ? List.of() : List.copyOf(headers);
        key = key == null ? new byte[0] : key.clone();
        value = value == null ? new byte[0] : value.clone();
    }

    @Override
    public int kind() {
        return 1;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof KafkaWalOutput kafka)) {
            return false;
        }
        return topicId == kafka.topicId && partition == kafka.partition
                && recordIndex == kafka.recordIndex && headers.equals(kafka.headers)
                && Arrays.equals(key, kafka.key) && Arrays.equals(value, kafka.value);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(topicId, partition, recordIndex, headers);
        result = 31 * result + Arrays.hashCode(key);
        result = 31 * result + Arrays.hashCode(value);
        return result;
    }
}
