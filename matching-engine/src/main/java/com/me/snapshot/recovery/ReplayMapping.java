package com.me.snapshot.recovery;

/**
 * 一条 Kafka 输入记录的定位信息 (topic/partition/offset)。
 *
 * <p>序列号 WAL 里的 {@code KafkaInputRef} 只记录位置；恢复回放时用它到 Kafka 取回
 * 下单 / 撤单原记录重新执行。{@code seq} 仅用于诊断与排序，不参与定位。
 */
public record ReplayMapping(String topic, int partition, long offset, long seq) {
}
