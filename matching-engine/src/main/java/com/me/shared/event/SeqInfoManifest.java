package com.me.shared.event;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * {@code me.seq-info} 的序列 manifest：一条 opSeq 的全部业务输出发布后发送，
 * 供下游做完整性校验与对账。
 *
 * <p>{@code perTopicCount} / {@code perTopicMaxIndex} 以业务 topic 为 key；
 * v1 只做完整性校验，不作为提交门槛。
 */
public record SeqInfoManifest(
        int version,
        int module,
        long opSeq,
        long writerEpoch,
        Map<String, Integer> perTopicCount,
        Map<String, Long> perTopicMaxIndex,
        long payloadHash,
        long occurredAt) {

    public SeqInfoManifest {
        perTopicCount = perTopicCount == null || perTopicCount.isEmpty()
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(perTopicCount));
        perTopicMaxIndex = perTopicMaxIndex == null || perTopicMaxIndex.isEmpty()
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(perTopicMaxIndex));
    }
}
