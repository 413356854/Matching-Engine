package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.history.FundsOp;
import com.exchange.common.history.FundsFlowRecord;
import com.exchange.common.history.FundsFlowRecordPool;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class FundsFlowBatchCodecTest {

    private static FundsFlowRecord record(long eventId, byte op) {
        return new FundsFlowRecord(
                eventId, 101L, 1, op, 9L, 0L,
                1_000L, 999_000L, 1_000L, 1_700_000_000_000_000L + eventId);
    }

    @Test
    void roundTripsAllFundsFlowFieldsAndPreservesSlotAndOrder() {
        FundsFlowRecord first = record(1L, FundsOp.FREEZE);
        FundsFlowRecord second = record(2L, FundsOp.SETTLE);

        byte[] payload = FundsFlowBatchCodec.encode(1, List.of(first, second));

        assertThat(FundsFlowBatchCodec.isBatch(payload)).isTrue();
        FundsFlowBatchCodec.Batch batch = FundsFlowBatchCodec.decode(payload);
        assertThat(batch.slot()).isEqualTo(1);
        assertThat(batch.records()).containsExactly(first, second);
        assertThat(payload).hasSize(
                FundsFlowBatchCodec.HEADER_LENGTH + 2 * FundsFlowBatchCodec.RECORD_LENGTH);
    }

    @Test
    void decodeIntoReusesPooledRecordsAcrossBatches() {
        FundsFlowRecordPool pool = new FundsFlowRecordPool(4);
        List<FundsFlowRecord> out = new ArrayList<>();
        FundsFlowRecord first = record(1L, FundsOp.FREEZE);
        FundsFlowRecord second = record(2L, FundsOp.SETTLE);
        byte[] payload = FundsFlowBatchCodec.encode(1, List.of(first, second));

        int slot = FundsFlowBatchCodec.decodeInto(payload, out, pool);
        assertThat(slot).isEqualTo(1);
        assertThat(out).containsExactly(first, second);
        assertThat(pool.used()).isEqualTo(2);
        FundsFlowRecord pooledFirst = out.get(0);

        // 归还后第二批复用同一批池对象；out 先被清空并得到同一实例的新字段。
        pool.reset();
        out.clear();
        FundsFlowRecord third = record(3L, FundsOp.DEPOSIT);
        byte[] next = FundsFlowBatchCodec.encode(0, List.of(third));
        assertThat(FundsFlowBatchCodec.decodeInto(next, out, pool)).isZero();
        assertThat(out).hasSize(1);
        assertThat(out.get(0)).isSameAs(pooledFirst);
        assertThat(out.get(0)).isEqualTo(third);
        assertThat(out.get(0).eventId()).isEqualTo(3L);
        assertThat(out.get(0).op()).isEqualTo(FundsOp.DEPOSIT);

        // 非法批次：抛异常且 out 已清空（调用方只需 reset 池）。
        out.add(new FundsFlowRecord());
        assertThatThrownBy(() -> FundsFlowBatchCodec.decodeInto(
                new byte[] {1, 2, 3}, out, pool))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(out).isEmpty();
    }

    @Test
    void encodeIntoMatchesEncodeHonorsSubRangeAndRejectsBadTargets() {
        FundsFlowRecord first = record(1L, FundsOp.FREEZE);
        FundsFlowRecord second = record(2L, FundsOp.SETTLE);
        FundsFlowRecord third = record(3L, FundsOp.DEPOSIT);
        List<FundsFlowRecord> records = List.of(first, second, third);
        byte[] expectedAll = FundsFlowBatchCodec.encode(2, records);
        byte[] expectedTail = FundsFlowBatchCodec.encode(2, List.of(second, third));

        byte[] target = new byte[FundsFlowBatchCodec.MAX_ENVELOPE_LENGTH];
        java.util.Arrays.fill(target, (byte) 0x7F);
        int length = FundsFlowBatchCodec.encodeInto(2, records, 0, records.size(), target);
        assertThat(length).isEqualTo(expectedAll.length);
        assertThat(java.util.Arrays.copyOf(target, length)).isEqualTo(expectedAll);
        // 超出写入长度的尾部保持不变（复用缓冲残留内容不影响本帧）。
        assertThat(target[length]).isEqualTo((byte) 0x7F);

        byte[] tailTarget = new byte[expectedTail.length];
        int tailLength = FundsFlowBatchCodec.encodeInto(2, records, 1, 3, tailTarget);
        assertThat(tailLength).isEqualTo(expectedTail.length);
        assertThat(tailTarget).isEqualTo(expectedTail);

        // 3 参重载编码整批。
        byte[] wholeTarget = new byte[expectedAll.length];
        assertThat(FundsFlowBatchCodec.encodeInto(2, records, wholeTarget))
                .isEqualTo(expectedAll.length);
        assertThat(wholeTarget).isEqualTo(expectedAll);

        assertThatThrownBy(() -> FundsFlowBatchCodec.encodeInto(0, List.of(), new byte[64]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FundsFlowBatchCodec.encodeInto(
                0, List.of(first), new byte[FundsFlowBatchCodec.HEADER_LENGTH]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("target too small");
        assertThatThrownBy(() -> FundsFlowBatchCodec.encodeInto(0, List.of(first), 0, 2, target))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FundsFlowBatchCodec.encodeInto(-1, List.of(first), target))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FundsFlowBatchCodec.encodeInto(0, null, target))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void decodeIntoHonorsLengthInsideLargerReusableBuffer() {
        FundsFlowRecord first = record(1L, FundsOp.FREEZE);
        FundsFlowRecord second = record(2L, FundsOp.SETTLE);
        byte[] payload = FundsFlowBatchCodec.encode(1, List.of(first, second));

        // 模拟消费端把 payload 拷入固定大小的复用缓冲：尾部有上一批的残留数据，必须按实际长度解码。
        byte[] reusable = new byte[FundsFlowBatchCodec.MAX_ENVELOPE_LENGTH];
        java.util.Arrays.fill(reusable, (byte) 0x55);
        System.arraycopy(payload, 0, reusable, 0, payload.length);

        FundsFlowRecordPool pool = new FundsFlowRecordPool(4);
        List<FundsFlowRecord> out = new ArrayList<>();
        int slot = FundsFlowBatchCodec.decodeInto(reusable, payload.length, out, pool);
        assertThat(slot).isEqualTo(1);
        assertThat(out).containsExactly(first, second);

        // length 超过实际字节（多出的填充字节会被当作尾部多余数据而拒绝）或超过数组长度均抛 IAE。
        assertThatThrownBy(() -> FundsFlowBatchCodec.decodeInto(
                reusable, payload.length + 1, out, pool))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(out).isEmpty();
        assertThatThrownBy(() -> FundsFlowBatchCodec.decodeInto(
                payload, payload.length + 1, out, pool))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too short");
    }

    @Test
    void rejectsEmptyInvalidAndCorruptedBatches() {
        assertThatThrownBy(() -> FundsFlowBatchCodec.encode(0, List.of()))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] payload = FundsFlowBatchCodec.encode(0, List.of(record(1L, FundsOp.DEPOSIT)));
        byte[] extra = new byte[payload.length + 1];
        System.arraycopy(payload, 0, extra, 0, payload.length);
        assertThatThrownBy(() -> FundsFlowBatchCodec.decode(extra))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FundsFlowBatchCodec.decode(
                java.util.Arrays.copyOf(payload, payload.length - 1)))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] wrongMagic = payload.clone();
        wrongMagic[0] ^= 1;
        assertThatThrownBy(() -> FundsFlowBatchCodec.decode(wrongMagic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");
    }
}
