package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.market.Side;
import com.exchange.common.rpc.TradeHistoryBatchCodec;
import com.exchange.marketdata.trade.RecentTradeCache;
import com.exchange.marketdata.trade.TradeRecord;
import com.exchange.marketdata.trade.TradeStreamConsumer;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 成交历史流只读扇出：Order 成交批次发到 {@code order-slot-0-trade-aeron}（1400）后，
 * marketdata/websocket 侧 {@link TradeStreamConsumer} 解码并写入 {@link RecentTradeCache}。
 */
class RecentTradeStreamTransportTest {

    private static final String CHANNEL = "aeron:ipc";

    @TempDir
    Path tempDir;

    @Test
    void consumesTradeHistoryBatchIntoRecentTradeCache() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        AeronSettings settings = new AeronSettings(aeronDir, CHANNEL, topology);
        RecentTradeCache cache = new RecentTradeCache();
        TradeStreamConsumer consumer = null;
        Publication publication = null;
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            int streamId = settings.orderTradeStream(0);
            consumer = new TradeStreamConsumer(aeron, CHANNEL, new int[] {streamId}, cache);
            consumer.start();
            final Publication pub = aeron.addPublication(CHANNEL, streamId);
            publication = pub;
            byte[] payload = TradeHistoryBatchCodec.encode(0, List.of(
                    new TradeHistoryRecord(21L, 1, 100L, 2L, 200L, 11L, 12L,
                            Side.BUY.code(), 1_700_000_000_000_000L),
                    new TradeHistoryRecord(22L, 1, 101L, 3L, 303L, 13L, 14L,
                            Side.SELL.code(), 1_700_000_001_000_000L)));
            UnsafeBuffer buffer = new UnsafeBuffer(payload);
            TestAwait.until(() -> {
                long result = pub.offer(buffer, 0, payload.length);
                return result >= 0L;
            }, 5_000L, "trade batch published");
            TestAwait.until(() -> cache.recent(1, 10).size() >= 2, 5_000L,
                    "recent trade cache filled");

            List<TradeRecord> trades = cache.recent(1, 10);
            assertThat(trades).containsExactly(
                    new TradeRecord(22L, 1, 101L, 3L, 303L, Side.SELL.code(),
                            1_700_000_001_000_000L),
                    new TradeRecord(21L, 1, 100L, 2L, 200L, Side.BUY.code(),
                            1_700_000_000_000_000L));
            assertThat(consumer.batchesReceived()).isEqualTo(1L);
            assertThat(consumer.recordsReceived()).isEqualTo(2L);
            assertThat(consumer.decodeErrors()).isZero();
            assertThat(consumer.statusJson())
                    .contains("\"batches\":1", "\"records\":2", "\"decodeErrors\":0");
        } finally {
            if (publication != null) {
                publication.close();
            }
            if (consumer != null) {
                consumer.close();
            }
            driver.close();
        }
    }
}
