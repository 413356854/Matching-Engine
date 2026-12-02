package com.me.kafka;

import com.me.aeron.SeqWatermarkClient;
import com.me.seq.protocol.ModuleId;

/**
 * 序列号模块持久化水位的查询入口。
 *
 * <p>业务线程在模块锁内只构造纯数据的 {@link DurabilityGate}；本类的查询由模块
 * committer 线程在真正 send 之前调用，不在 accountLock / orderLock 内执行。
 *
 * <p>{@link #await} 只查询一次并返回当前水位；是否已覆盖目标 {@code linkSeq}
 * 由调用方比较，未覆盖时的重试与超时也由调用方负责。
 */
public final class DurabilityGateService {

    private final SeqWatermarkClient client;

    public DurabilityGateService(SeqWatermarkClient client) {
        this.client = client;
    }

    /**
     * 查询 (module, linkType) 当前已持久化的最大链路序号；查询失败返回 0。
     *
     * @throws IllegalStateException 水位客户端未启动；调用方应停止发送 Kafka 并进入 fatal
     */
    public long await(ModuleId module, int linkType) {
        if (!client.isRunning()) {
            throw new IllegalStateException("seq watermark client is not running");
        }
        return client.durableLinkSeq(module, linkType);
    }
}
