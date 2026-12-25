package com.exchange.wal.consumed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.WalCorruptionException;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.zip.CRC32C;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WalConsumedCommitLogTest {

    @TempDir
    Path tempDir;

    @Test
    void codecRoundTripsGlobalProgressAndAllAccountAppliedSnapshots() {
        WalConsumedCommit commit = new WalConsumedCommit(
                7L,
                List.of(
                        new WalConsumedProgress(
                                0, WalBatchRecord.TypeSource.ORDER_INSERT, 11L),
                        new WalConsumedProgress(
                                2, WalConsumedMsgType.ACCOUNT, 3L),
                        new WalConsumedProgress(
                                0, WalConsumedMsgType.ORDER_CANCEL, 5L)),
                List.of(
                        new WalAccountAppliedSnapshot(3L, List.of(
                                new WalOrderAppliedProgress(0, 7L, 8L))),
                        WalAccountAppliedSnapshot.EMPTY,
                        new WalAccountAppliedSnapshot(1L, List.of(
                                new WalOrderAppliedProgress(1, 2L, 0L)))),
                List.of(12L, 0L),
                List.of(4L));
        WalConsumedCommit decoded =
                WalConsumedCommitCodec.decode(WalConsumedCommitCodec.encode(commit));
        assertThat(decoded).isEqualTo(commit);
    }

    @Test
    void decodesLegacyVersionOneRecordWithZeroDistributedWatermarks() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(WalConsumedCommitCodec.MAGIC);
        out.writeShort(WalConsumedCommitCodec.LEGACY_VERSION_1);
        out.writeShort(0);
        out.writeLong(7L);
        out.writeInt(1);
        out.writeInt(0);
        out.writeByte(WalConsumedMsgType.ORDER_INSERT.code());
        out.writeLong(11L);
        out.writeInt(1);
        out.writeInt(0);
        out.writeLong(5L);
        out.writeInt(1);
        out.writeInt(0);
        out.writeLong(3L);
        out.writeLong(4L);
        CRC32C crc = new CRC32C();
        crc.update(bytes.toByteArray());
        out.writeInt((int) crc.getValue());
        out.flush();

        WalConsumedCommit decoded = WalConsumedCommitCodec.decode(bytes.toByteArray());
        assertThat(decoded.commitSeq()).isEqualTo(7L);
        assertThat(decoded.progress()).containsExactly(new WalConsumedProgress(
                0, WalConsumedMsgType.ORDER_INSERT, 11L));
        assertThat(decoded.accountApplied()).containsExactly(
                new WalAccountAppliedSnapshot(5L,
                        List.of(new WalOrderAppliedProgress(0, 3L, 4L))));
        assertThat(decoded.orderDistributed()).isEmpty();
        assertThat(decoded.accountDistributed()).isEmpty();
    }

    @Test
    void tornTailFrameIsDiscardedRepairedAndAppendContinues() throws Exception {
        Path root = tempDir.resolve("wal");
        WalConsumedCommit first = commit(1L, 0L);
        WalConsumedCommit second = commit(2L, 3L);
        WalConsumedCommitLog.append(root, first);
        WalConsumedCommitLog.append(root, second);
        long goodSize = Files.size(WalConsumedCommitLog.path(root));
        // 写一条不完整尾帧（模拟写入中宕机）。
        Files.write(WalConsumedCommitLog.path(root), new byte[]{0, 0, 0, 50, 1, 2, 3},
                StandardOpenOption.APPEND);

        WalConsumedCommit recovered = WalConsumedCommitLog.loadLastAndRepair(root);
        assertThat(recovered).isEqualTo(second);
        assertThat(Files.size(WalConsumedCommitLog.path(root))).isEqualTo(goodSize);

        WalConsumedCommit third = commit(3L, 6L);
        WalConsumedCommitLog.append(root, third);
        assertThat(WalConsumedCommitLog.last(root)).isEqualTo(third);
    }

    @Test
    void appenderReusesOneFileChannelForMultipleFrames() {
        Path root = tempDir.resolve("wal-appender");
        WalConsumedCommit first = commit(1L, 0L);
        WalConsumedCommit second = commit(2L, 3L);
        WalConsumedCommit third = commit(3L, 6L);
        try (WalConsumedCommitLog.Appender appender =
                new WalConsumedCommitLog.Appender(root)) {
            appender.append(first);
            appender.append(second);
            appender.append(third);
        }
        WalConsumedCommitLog.ScanResult scan = WalConsumedCommitLog.scan(root);
        assertThat(scan.records()).containsExactly(first, second, third);
        assertThat(scan.tailTruncated()).isFalse();
        assertThat(scan.validBytes()).isEqualTo(scan.fileSize());
    }

    @Test
    void validFrameWithCorruptPayloadCrcIsReportedAsLogCorruption() {
        WalConsumedCommit commit = commit(1L, 2L);
        byte[] payload = WalConsumedCommitCodec.encode(commit);
        payload[payload.length - 1] ^= 0x1;
        assertThatThrownBy(() -> WalConsumedCommitCodec.decode(payload))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CRC");
    }

    @Test
    void nonIncreasingGlobalCommitSequenceIsRejected() {
        Path root = tempDir.resolve("wal");
        WalConsumedCommitLog.append(root, commit(2L, 1L));
        WalConsumedCommitLog.append(root, commit(1L, 2L));
        assertThatThrownBy(() -> WalConsumedCommitLog.scan(root))
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("not increasing");
    }

    private static WalConsumedCommit commit(long commitSeq, long accountSeq) {
        return new WalConsumedCommit(
                commitSeq,
                List.of(
                        new WalConsumedProgress(
                                0, WalBatchRecord.TypeSource.ORDER_INSERT, Math.max(1L, accountSeq)),
                        new WalConsumedProgress(
                                0, WalConsumedMsgType.ACCOUNT, accountSeq)),
                List.of(new WalAccountAppliedSnapshot(
                        accountSeq, List.of(new WalOrderAppliedProgress(0, 0L, 0L)))));
    }
}
