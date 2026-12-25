package com.exchange.bootstrap.service;

import io.aeron.Publication;
import java.util.Objects;

/**
 * 生产启动回放期间暂存的一条 Aeron 出站消息。
 *
 * <p>消息在 WAL 完成重启通知前只保存在本地集合；通知成功后再通过原 Publication 发送。
 * {@code bestEffort=true} 对应盘口快照等本来允许丢弃的可选输出，其余输出必须写入成功。</p>
 */
public record AeronReplayOutput(
        int slot,
        Publication publication,
        byte[] payload,
        boolean bestEffort) {

    public AeronReplayOutput {
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        publication = Objects.requireNonNull(publication, "publication must not be null");
        payload = Objects.requireNonNull(payload, "payload must not be null").clone();
    }
}
