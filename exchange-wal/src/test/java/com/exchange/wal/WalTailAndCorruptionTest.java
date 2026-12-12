package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WalTailAndCorruptionTest {

    @TempDir
    Path tempDir;

    private Path writeRecords(WalConfig config, int shardId, int count) throws Exception {
        Path walDir = tempDir.resolve("wal-" + shardId + "-" + count);
        try (WalWriter writer = new WalWriter(walDir, shardId, config)) {
            for (int i = 1; i <= count; i++) {
                writer.append(i, 1, WalTestSupport.payload("event-" + i));
            }
            writer.commit();
        }
        return walDir;
    }

    @Test
    void tornTailIsReportedAndRepaired() throws Exception {
        WalConfig config = new WalConfig(4096, 64, 0L, 1024);
        Path walDir = writeRecords(config, 1, 10);
        Path segment = WalTestSupport.lastSegment(walDir);
        long validSize = Files.size(segment);
        WalTestSupport.appendBytes(segment, new byte[] {1, 2, 3, 4, 5});

        WalReadResult result = new WalReader(walDir, 1).readAll();
        assertThat(result.tailTruncated()).isTrue();
        assertThat(result.records()).hasSize(10);
        assertThat(result.validBytes()).isEqualTo(validSize);
        assertThat(result.truncatedFile()).isEqualTo(segment);

        WalFiles.truncate(segment, result.validBytes());
        try (WalWriter writer = new WalWriter(walDir, 1, config)) {
            writer.append(11, 1, WalTestSupport.payload("event-11"));
            writer.commit();
        }
        WalReadResult repaired = new WalReader(walDir, 1).readAll();
        assertThat(repaired.tailTruncated()).isFalse();
        assertThat(repaired.records()).hasSize(11);
        assertThat(repaired.lastSequence()).isEqualTo(11L);
    }

    @Test
    void partiallyTruncatedLastRecordIsTornTail() throws Exception {
        WalConfig config = new WalConfig(4096, 64, 0L, 1024);
        Path walDir = writeRecords(config, 2, 3);
        Path segment = WalTestSupport.lastSegment(walDir);
        WalTestSupport.truncate(segment, Files.size(segment) - 3L);

        WalReadResult result = new WalReader(walDir, 2).readAll();
        assertThat(result.tailTruncated()).isTrue();
        assertThat(result.records()).hasSize(2);
    }

    @Test
    void middleRecordCorruptionFailsFast() throws Exception {
        WalConfig config = new WalConfig(4096, 64, 0L, 1024);
        Path walDir = writeRecords(config, 3, 3);
        Path segment = WalTestSupport.lastSegment(walDir);
        WalTestSupport.flipByte(segment, WalFormat.HEADER_LENGTH + 2L); // payload of first record

        assertThatThrownBy(() -> new WalReader(walDir, 3).readAll())
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("CRC");
    }

    @Test
    void corruptionInNonLastSegmentFailsFast() throws Exception {
        WalConfig config = new WalConfig(128, 64, 0L, 1024);
        Path walDir = writeRecords(config, 4, 4);
        var segments = WalFiles.segments(walDir);
        assertThat(segments.size()).isGreaterThanOrEqualTo(2);
        WalTestSupport.flipByte(segments.get(0), WalFormat.HEADER_LENGTH + 1L);

        assertThatThrownBy(() -> new WalReader(walDir, 4).readAll())
                .isInstanceOf(WalCorruptionException.class);
    }

    @Test
    void invalidMagicFailsFastUnlessZeroTail() throws Exception {
        WalConfig config = new WalConfig(4096, 64, 0L, 1024);
        Path walDir = writeRecords(config, 5, 2);
        Path segment = WalTestSupport.lastSegment(walDir);
        WalTestSupport.flipByte(segment, 0L); // magic of first record

        assertThatThrownBy(() -> new WalReader(walDir, 5).readAll())
                .isInstanceOf(WalCorruptionException.class);
    }
}