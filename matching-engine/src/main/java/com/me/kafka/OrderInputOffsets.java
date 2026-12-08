package com.me.kafka;

import java.util.Map;
import java.util.TreeMap;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/**
 * 下单 / 撤单输入 topic 的 per-{@code (topic, partition)} 已应用最大 offset。
 *
 * <p>数据来源：
 * <ul>
 *   <li>admin 消费 {@code me.order.offset-seq-batch} 的 {@code OrderOffsetSeq} 条目；</li>
 *   <li>回放时 order WAL 记录里的 {@code KafkaInputRef}。</li>
 * </ul>
 *
 * <p>只保存「最后已应用 offset」（不是 next offset）；consumer 起点 = 该值 + 1。
 * key 必须同时包含 topic 和 partition：order-commands 与 order-cancels 的分区号会重叠。
 *
 * <p>JSON 形如：
 * <pre>
 * {"me.order.commands-batch":{"0":123,"1":456},"me.order.cancels-batch":{"0":789}}
 * </pre>
 *
 * <p>本类只被单个消费 / 回放线程使用；{@link #merge} 取 max，天然幂等。
 */
public final class OrderInputOffsets {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final TypeReference<Map<String, Map<Integer, Long>>> JSON_TYPE =
            new TypeReference<>() {
            };

    /** topic → partition → 最后已应用 offset。 */
    private final Map<String, Map<Integer, Long>> offsets = new TreeMap<>();

    /** 合并一条输入记录的位置；同一 key 取 max。 */
    public void merge(String topic, int partition, long offset) {
        if (topic == null || topic.isBlank() || offset < 0) {
            return;
        }
        offsets.computeIfAbsent(topic, ignored -> new TreeMap<>())
                .merge(partition, offset, Math::max);
    }

    /** 合并另一个 map（取 max）。 */
    public void mergeAll(OrderInputOffsets other) {
        if (other == null) {
            return;
        }
        for (Map.Entry<String, Map<Integer, Long>> topicEntry : other.offsets.entrySet()) {
            for (Map.Entry<Integer, Long> partitionEntry : topicEntry.getValue().entrySet()) {
                merge(topicEntry.getKey(), partitionEntry.getKey(), partitionEntry.getValue());
            }
        }
    }

    /** 最后已应用 offset；不存在返回 -1。 */
    public long lastOffset(String topic, int partition) {
        Map<Integer, Long> byPartition = offsets.get(topic);
        if (byPartition == null) {
            return -1L;
        }
        Long value = byPartition.get(partition);
        return value == null ? -1L : value;
    }

    /** consumer 起点；不存在返回 -1。 */
    public long nextOffset(String topic, int partition) {
        long last = lastOffset(topic, partition);
        return last < 0 ? -1L : last + 1L;
    }

    public boolean isEmpty() {
        return offsets.isEmpty();
    }

    /** 深拷贝快照，供调用方遍历。 */
    public Map<String, Map<Integer, Long>> snapshot() {
        Map<String, Map<Integer, Long>> copy = new TreeMap<>();
        for (Map.Entry<String, Map<Integer, Long>> entry : offsets.entrySet()) {
            copy.put(entry.getKey(), new TreeMap<>(entry.getValue()));
        }
        return copy;
    }

    /** 序列化为 JSON；空 map 输出 "{}"。 */
    public String toJson() {
        try {
            return MAPPER.writeValueAsString(offsets);
        } catch (Exception e) {
            throw new IllegalStateException("failed to encode order input offsets", e);
        }
    }

    /** 从 JSON 反序列化；null / 空串返回空 map。 */
    public static OrderInputOffsets fromJson(String json) {
        OrderInputOffsets result = new OrderInputOffsets();
        if (json == null || json.isBlank()) {
            return result;
        }
        try {
            Map<String, Map<Integer, Long>> parsed = MAPPER.readValue(json, JSON_TYPE);
            if (parsed != null) {
                for (Map.Entry<String, Map<Integer, Long>> topicEntry : parsed.entrySet()) {
                    if (topicEntry.getValue() == null) {
                        continue;
                    }
                    for (Map.Entry<Integer, Long> partitionEntry : topicEntry.getValue().entrySet()) {
                        if (partitionEntry.getValue() != null) {
                            result.merge(topicEntry.getKey(), partitionEntry.getKey(),
                                    partitionEntry.getValue());
                        }
                    }
                }
            }
            return result;
        } catch (Exception e) {
            throw new IllegalArgumentException("failed to decode order input offsets JSON", e);
        }
    }
}
