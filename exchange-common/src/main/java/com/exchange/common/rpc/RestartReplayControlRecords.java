package com.exchange.common.rpc;

/**
 * 重启回放产出的水位控制记录规范化工具。
 *
 * <p>WAL 的 FBRC/SBRC/FARC 记录正常情况下携带原入站批次的消费消息数，供 WAL 消费时
 * 回补三个水位平衡计数器。重启回放会重建并重新产出这些记录，但它们对应的扣减/回补在
 * 重启前已经发生或由重启流程统一处理；若仍携带原记录数，WAL 再次消费会额外
 * {@code addAndGet}，使水位超过平衡值。</p>
 *
 * <p>回放目标的输出在写入 Aeron 前可调用 {@link #watermarkNeutral(byte[])}：仅识别
 * FBRC/SBRC/FARC 三种控制记录并返回 {@code consumedCount=0} 的副本；业务命令、原始
 * ORDER 消息和其它 payload 原样返回。正常业务流量不得调用，必须保留真实消费消息数。</p>
 */
public final class RestartReplayControlRecords {

    private RestartReplayControlRecords() {
    }

    /**
     * 返回水位中性副本：FBRC/SBRC/FARC 的 {@code consumedCount} 置为 0，其它 payload
     * 原样返回。仅用于重启回放产出；魔数匹配但内容损坏时抛异常。
     */
    public static byte[] watermarkNeutral(byte[] payload) {
        if (payload == null) {
            return null;
        }
        if (FreezeBatchRecordCodec.isRecord(payload)) {
            FreezeBatchRecordCodec.Record record = FreezeBatchRecordCodec.decode(payload);
            return record.consumedCount() == FreezeBatchRecordCodec.WATERMARK_NEUTRAL_COUNT
                    ? payload
                    : FreezeBatchRecordCodec.encode(
                            record.slot(), record.sequence(),
                            FreezeBatchRecordCodec.WATERMARK_NEUTRAL_COUNT);
        }
        if (SettleBatchRecordCodec.isRecord(payload)) {
            SettleBatchRecordCodec.Record record = SettleBatchRecordCodec.decode(payload);
            return record.consumedCount() == SettleBatchRecordCodec.WATERMARK_NEUTRAL_COUNT
                    ? payload
                    : SettleBatchRecordCodec.encode(
                            record.slot(), record.sequence(),
                            SettleBatchRecordCodec.WATERMARK_NEUTRAL_COUNT);
        }
        if (FreezeAckBatchRecordCodec.isRecord(payload)) {
            FreezeAckBatchRecordCodec.Record record =
                    FreezeAckBatchRecordCodec.decode(payload);
            return record.consumedCount()
                            == FreezeAckBatchRecordCodec.WATERMARK_NEUTRAL_COUNT
                    ? payload
                    : FreezeAckBatchRecordCodec.encode(
                            record.slot(), record.sequence(),
                            FreezeAckBatchRecordCodec.WATERMARK_NEUTRAL_COUNT,
                            record.orderApplied());
        }
        return payload;
    }
}
