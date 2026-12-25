package com.exchange.wal.consumed;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

/** 每个 Account Slot 的 applied 独立保存；Order 查询跨 Account Slot 取最大值。 */
class WalAppliedWatermarksTest {

    @Test
    void keepsPerAccountSlotsIndependentAndQueriesOrderAppliedByMaximum() {
        WalAppliedWatermarks applied = new WalAppliedWatermarks(2, 2);
        applied.recordFarc(0, 3L, List.of(
                new WalOrderAppliedProgress(0, 10L, 11L),
                new WalOrderAppliedProgress(1, 0L, 3L)));
        applied.recordFarc(1, 2L, List.of(
                new WalOrderAppliedProgress(0, 20L, 1L),
                new WalOrderAppliedProgress(1, 4L, 5L)));

        assertThat(applied.accountApplied(0)).isEqualTo(3L);
        assertThat(applied.accountApplied(1)).isEqualTo(2L);
        assertThat(applied.maxOrderInsertApplied(0)).isEqualTo(20L);
        assertThat(applied.maxOrderUpdateApplied(0)).isEqualTo(11L);
        assertThat(applied.maxOrderInsertApplied(1)).isEqualTo(4L);
        assertThat(applied.maxOrderUpdateApplied(1)).isEqualTo(5L);
        assertThat(applied.snapshot(0).orderInsertAppliedSeq(0)).isEqualTo(10L);
        assertThat(applied.snapshot(1).orderInsertAppliedSeq(0)).isEqualTo(20L);

        // 重复/滞后确认不会把最大值降回去。
        applied.recordFarc(0, 1L, List.of(
                new WalOrderAppliedProgress(0, 1L, 1L)));
        assertThat(applied.accountApplied(0)).isEqualTo(3L);
        assertThat(applied.maxOrderInsertApplied(0)).isEqualTo(20L);
        assertThat(applied.snapshot(0).orderUpdateAppliedSeq(0)).isEqualTo(11L);
    }
}
