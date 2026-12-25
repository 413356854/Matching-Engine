package com.exchange.wal.consumed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.wal.MessageWalKind;
import com.exchange.wal.WalBatchRecord;
import java.util.List;
import org.junit.jupiter.api.Test;

class WalConsumedCheckpointCodecTest {

    @Test
    void roundTripsAllChannelProgressAndTriggerMetadata() {
        WalConsumedCheckpoint checkpoint = new WalConsumedCheckpoint(
                MessageWalKind.ORDER,
                1,
                1_001L,
                2_000L,
                WalBatchRecord.TypeSource.ORDER_UPDATE,
                List.of(
                        new WalConsumedProgress(1, WalBatchRecord.TypeSource.ACCOUNT, 0L),
                        new WalConsumedProgress(1, WalBatchRecord.TypeSource.ORDER_UPDATE, 2_000L),
                        new WalConsumedProgress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 1_999L),
                        new WalConsumedProgress(1, WalBatchRecord.TypeSource.ORDER_INSERT, 1_998L),
                        new WalConsumedProgress(0, WalBatchRecord.TypeSource.ACCOUNT, 2_001L)));

        byte[] bytes = WalConsumedCheckpointCodec.encode(checkpoint);
        WalConsumedCheckpoint decoded = WalConsumedCheckpointCodec.decode(bytes);

        assertThat(decoded).isEqualTo(checkpoint);
        assertThat(decoded.walKind()).isEqualTo(MessageWalKind.ORDER);
        assertThat(decoded.slotSource()).isEqualTo(1);
        assertThat(decoded.fromSequence()).isEqualTo(1_001L);
        assertThat(decoded.toSequence()).isEqualTo(2_000L);
        assertThat(decoded.triggerMsgType())
                .isEqualTo(WalBatchRecord.TypeSource.ORDER_UPDATE);
        assertThat(decoded.batchRecordsInFile()).isEqualTo(1_000L);
        assertThat(decoded.progress()).extracting(WalConsumedProgress::slotSource)
                .containsExactly(0, 0, 1, 1, 1);
    }

    @Test
    void roundTripsSettleAckConsumedChannels() {
        WalConsumedCheckpoint checkpoint = new WalConsumedCheckpoint(
                MessageWalKind.ORDER,
                0,
                1L,
                4L,
                WalBatchRecord.TypeSource.ORDER_UPDATE,
                List.of(
                        new WalConsumedProgress(
                                0, WalBatchRecord.TypeSource.ORDER_UPDATE, 4L),
                        new WalConsumedProgress(
                                0, WalConsumedMsgType.ORDER_CANCEL, 7L),
                        new WalConsumedProgress(
                                0, WalConsumedMsgType.ORDER_FREEZE_ACK, 8L)));

        WalConsumedCheckpoint decoded = WalConsumedCheckpointCodec.decode(
                WalConsumedCheckpointCodec.encode(checkpoint));

        assertThat(decoded).isEqualTo(checkpoint);
        assertThat(decoded.progress()).containsExactly(
                new WalConsumedProgress(
                        0, WalBatchRecord.TypeSource.ORDER_UPDATE, 4L),
                new WalConsumedProgress(
                        0, WalConsumedMsgType.ORDER_CANCEL, 7L),
                new WalConsumedProgress(
                        0, WalConsumedMsgType.ORDER_FREEZE_ACK, 8L));
    }

    @Test
    void versionTwoRoundTripsOnlyThisAccountSlotsAppliedSnapshot() {
        WalAccountAppliedSnapshot applied = new WalAccountAppliedSnapshot(
                3L,
                List.of(
                        new WalOrderAppliedProgress(0, 7L, 8L),
                        new WalOrderAppliedProgress(1, 0L, 2L)));
        WalConsumedCheckpoint checkpoint = new WalConsumedCheckpoint(
                MessageWalKind.ACCOUNT,
                1,
                1_001L,
                2_000L,
                WalBatchRecord.TypeSource.ACCOUNT,
                List.of(
                        new WalConsumedProgress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 5L),
                        new WalConsumedProgress(1, WalBatchRecord.TypeSource.ACCOUNT, 2_000L)),
                applied);

        byte[] bytes = WalConsumedCheckpointCodec.encode(checkpoint);
        assertThat(((bytes[4] & 0xFF) << 8) | (bytes[5] & 0xFF))
                .isEqualTo(WalConsumedCheckpointCodec.APPLIED_VERSION);
        WalConsumedCheckpoint decoded = WalConsumedCheckpointCodec.decode(bytes);
        assertThat(decoded).isEqualTo(checkpoint);
        assertThat(decoded.accountApplied()).isEqualTo(applied);
    }

    @Test
    void rejectsTruncationCrcMismatchAndInvalidTriggerProgress() {
        WalConsumedCheckpoint checkpoint = new WalConsumedCheckpoint(
                MessageWalKind.ACCOUNT,
                0,
                1L,
                4L,
                WalBatchRecord.TypeSource.ACCOUNT,
                List.of(
                        new WalConsumedProgress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 0L),
                        new WalConsumedProgress(0, WalBatchRecord.TypeSource.ACCOUNT, 4L)));
        byte[] bytes = WalConsumedCheckpointCodec.encode(checkpoint);

        assertThatThrownBy(() -> WalConsumedCheckpointCodec.decode(
                java.util.Arrays.copyOf(bytes, WalConsumedCheckpointCodec.HEADER_LENGTH)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too short");
        byte[] corrupted = bytes.clone();
        corrupted[WalConsumedCheckpointCodec.HEADER_LENGTH + 2] ^= 0x1;
        assertThatThrownBy(() -> WalConsumedCheckpointCodec.decode(corrupted))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CRC");

        assertThatThrownBy(() -> new WalConsumedCheckpoint(
                MessageWalKind.ACCOUNT, 0, 1L, 4L,
                WalBatchRecord.TypeSource.ACCOUNT,
                List.of(new WalConsumedProgress(
                        0, WalBatchRecord.TypeSource.ACCOUNT, 3L))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trigger progress");
        assertThatThrownBy(() -> new WalConsumedCheckpoint(
                MessageWalKind.ORDER, 0, 1L, 4L,
                WalBatchRecord.TypeSource.ORDER_UPDATE,
                List.of(
                        new WalConsumedProgress(
                                0, WalBatchRecord.TypeSource.ORDER_INSERT, 9L),
                        new WalConsumedProgress(
                                0, WalBatchRecord.TypeSource.ORDER_UPDATE, 4L))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ahead of triggering file");
    }
}
