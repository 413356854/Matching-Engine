package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.util.Properties;
import org.junit.jupiter.api.Test;

class HistoryArchiveConfigTest {

    @Test
    void defaultsUseDedicatedArchiveDirAndReplayStreams() {
        HistoryArchiveConfig config = HistoryArchiveConfig.defaults();

        assertThat(config.archiveDir()).isEqualTo(Path.of("./data/aeron-archive"));
        assertThat(config.controlChannel()).isEqualTo("aeron:udp?endpoint=localhost:18010");
        assertThat(config.segmentFileLength()).isEqualTo(64 * 1024 * 1024);
        assertThat(config.fileSyncLevel()).isZero();
        assertThat(config.replayChannel()).isEqualTo("aeron:ipc");
        assertThat(config.orderReplayStreamBase()).isEqualTo(5_000);
        assertThat(config.tradeReplayStreamBase()).isEqualTo(5_100);
        assertThat(config.fundsReplayStreamBase()).isEqualTo(5_200);
    }

    @Test
    void parsesPropertiesAndSizes() {
        Properties properties = new Properties();
        properties.setProperty("history.archive.dir", "./data/custom-archive");
        properties.setProperty("history.archive.control-channel", "aeron:udp?endpoint=localhost:18020");
        properties.setProperty("history.archive.segment-file-length", "128m");
        properties.setProperty("history.archive.file-sync-level", "1");
        properties.setProperty("history.replay.channel", "aeron:ipc?term-length=8m");
        properties.setProperty("history.replay.order-history-stream-base", "6000");
        properties.setProperty("history.replay.trade-stream-base", "6100");
        properties.setProperty("history.replay.funds-stream-base", "6200");

        HistoryArchiveConfig config = HistoryArchiveConfig.from(properties);

        assertThat(config.archiveDir()).isEqualTo(Path.of("./data/custom-archive"));
        assertThat(config.controlChannel()).isEqualTo("aeron:udp?endpoint=localhost:18020");
        assertThat(config.segmentFileLength()).isEqualTo(128 * 1024 * 1024);
        assertThat(config.fileSyncLevel()).isEqualTo(1);
        assertThat(config.replayChannel()).isEqualTo("aeron:ipc?term-length=8m");
        assertThat(config.orderReplayStreamBase()).isEqualTo(6_000);
        assertThat(config.tradeReplayStreamBase()).isEqualTo(6_100);
        assertThat(config.fundsReplayStreamBase()).isEqualTo(6_200);
    }

    @Test
    void rejectsNonUdpControlChannel() {
        assertThatThrownBy(() -> new HistoryArchiveConfig(
                Path.of("./archive"), "aeron:ipc", 64 * 1024 * 1024, 0,
                "aeron:ipc", 5_000, 5_100))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("control-channel");
    }
}
