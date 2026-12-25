package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineSnapshot;
import com.exchange.marketdata.stream.KlineSnapshotPublisher;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.websocket.service.KlineSnapshotCache;
import com.exchange.websocket.service.KlineSnapshotConsumer;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * marketdata 最新 K 线队列发布与 websocket 消费：KlineSnapshotPublisher 把内存 K 线以
 * KlineSnapshotCodec 发到 {@code kline-aeron}（默认 Stream 1900），KlineSnapshotConsumer
 * 解码后写入 KlineSnapshotCache。
 */
class KlineSnapshotTransportTest {

    private static final String CHANNEL = "aeron:ipc";

    @TempDir
    Path tempDir;

    @Test
    void publishesKlineSnapshotsAndConsumerCachesLatest() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        AeronSettings settings = new AeronSettings(aeronDir, CHANNEL, topology);
        KlineSnapshotCache cache = new KlineSnapshotCache(
                List.of(KlineInterval.ONE_MINUTE, KlineInterval.FIVE_MINUTES));
        KlineSnapshotConsumer consumer = null;
        Publication publication = null;
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            publication = aeron.addPublication(CHANNEL, settings.klineStream());
            consumer = new KlineSnapshotConsumer(
                    aeron, CHANNEL, settings.klineStream(), cache);
            consumer.start();
            KlineSnapshotPublisher publisher = new KlineSnapshotPublisher(publication);

            KlineSnapshot m1 = new KlineSnapshot(
                    1, KlineInterval.ONE_MINUTE, 1_766_301_600_000_000L,
                    100L, 102L, 99L, 101L, 10L, 1_009L, 4L);
            KlineSnapshot m5 = new KlineSnapshot(
                    1, KlineInterval.FIVE_MINUTES, 1_766_301_600_000_000L,
                    100L, 102L, 99L, 101L, 10L, 1_009L, 4L);
            TestAwait.until(() -> {
                publisher.onKline(toKline(m1));
                publisher.onKline(toKline(m5));
                return cache.size() >= 2;
            }, 5_000L, "kline snapshots cached");
            assertThat(publisher.published()).isPositive();
            assertThat(publisher.streamId()).isEqualTo(1_900);

            assertThat(cache.latest(1)).containsExactly(m1, m5);
            assertThat(consumer.snapshotsReceived()).isGreaterThanOrEqualTo(2L);
            assertThat(consumer.decodeErrors()).isZero();
            publisher.close();
            publication = null;
        } finally {
            if (consumer != null) {
                consumer.close();
            }
            if (publication != null) {
                publication.close();
            }
            driver.close();
        }
    }

    private static Kline toKline(KlineSnapshot snapshot) {
        return new Kline(
                snapshot.symbolId(),
                "BTCUSDT",
                snapshot.interval(),
                snapshot.bucketStartMicros(),
                snapshot.openPrice(),
                snapshot.highPrice(),
                snapshot.lowPrice(),
                snapshot.closePrice(),
                snapshot.volume(),
                snapshot.amount(),
                snapshot.tradeCount(),
                0,
                1L);
    }
}
