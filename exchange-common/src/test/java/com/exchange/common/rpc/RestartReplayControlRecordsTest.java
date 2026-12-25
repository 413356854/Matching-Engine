package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

/** 重启回放产出规范化：水位控制记录的 consumedCount 置 0，业务记录不动。 */
class RestartReplayControlRecordsTest {

    @Test
    void zerosOnlyFreezeSettleAndFreezeAckWatermarkControlRecordCounts() {
        byte[] originalFreeze = FreezeBatchRecordCodec.encode(2, 101L, 7);
        byte[] originalSettle = SettleBatchRecordCodec.encode(3, 202L, 8);
        byte[] originalFreezeAck = FreezeAckBatchRecordCodec.encode(4, 303L, 9);

        byte[] freeze = RestartReplayControlRecords.watermarkNeutral(originalFreeze);
        byte[] settle = RestartReplayControlRecords.watermarkNeutral(originalSettle);
        byte[] freezeAck = RestartReplayControlRecords.watermarkNeutral(originalFreezeAck);

        FreezeBatchRecordCodec.Record freezeRecord = FreezeBatchRecordCodec.decode(freeze);
        SettleBatchRecordCodec.Record settleRecord = SettleBatchRecordCodec.decode(settle);
        FreezeAckBatchRecordCodec.Record freezeAckRecord =
                FreezeAckBatchRecordCodec.decode(freezeAck);
        assertThat(freezeRecord.slot()).isEqualTo(2);
        assertThat(freezeRecord.sequence()).isEqualTo(101L);
        assertThat(freezeRecord.consumedCount())
                .isEqualTo(FreezeBatchRecordCodec.WATERMARK_NEUTRAL_COUNT);
        assertThat(settleRecord.slot()).isEqualTo(3);
        assertThat(settleRecord.sequence()).isEqualTo(202L);
        assertThat(settleRecord.consumedCount())
                .isEqualTo(SettleBatchRecordCodec.WATERMARK_NEUTRAL_COUNT);
        assertThat(freezeAckRecord.slot()).isEqualTo(4);
        assertThat(freezeAckRecord.sequence()).isEqualTo(303L);
        assertThat(freezeAckRecord.consumedCount())
                .isEqualTo(FreezeAckBatchRecordCodec.WATERMARK_NEUTRAL_COUNT);

        // 原 payload 不被修改；已是 0 的规范化副本幂等返回自身。
        assertThat(FreezeBatchRecordCodec.decode(originalFreeze).consumedCount()).isEqualTo(7);
        assertThat(SettleBatchRecordCodec.decode(originalSettle).consumedCount()).isEqualTo(8);
        assertThat(FreezeAckBatchRecordCodec.decode(originalFreezeAck).consumedCount())
                .isEqualTo(9);
        assertThat(RestartReplayControlRecords.watermarkNeutral(freeze)).isSameAs(freeze);
    }

    @Test
    void leavesBusinessPayloadsByteForByteUntouched() {
        byte[] freezeBatch = AccountCommandBatchCodec.encode(List.of(
                AccountCommandCodec.encodeFreeze(101L, 1L, 1L, 1, 0, 10L)));
        byte[] singleCommand = AccountCommandCodec.encodeRelease(101L, 1L, 0, 10L);
        byte[] orderIngress = OrderIngressCodec.encodeFreezeAck(
                1L, 1L, 101L, 1, (byte) 0, 1);

        assertThat(RestartReplayControlRecords.watermarkNeutral(freezeBatch))
                .isSameAs(freezeBatch);
        assertThat(RestartReplayControlRecords.watermarkNeutral(singleCommand))
                .isSameAs(singleCommand);
        assertThat(RestartReplayControlRecords.watermarkNeutral(orderIngress))
                .isSameAs(orderIngress);
        assertThat(RestartReplayControlRecords.watermarkNeutral(null)).isNull();
    }

    @Test
    void failsFastForDamagedRecordWithControlMagic() {
        byte[] freeze = FreezeBatchRecordCodec.encode(0, 1L, 1);
        byte[] damaged = new byte[freeze.length - 1];
        System.arraycopy(freeze, 0, damaged, 0, damaged.length);
        assertThatThrownBy(() ->
                RestartReplayControlRecords.watermarkNeutral(damaged))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
