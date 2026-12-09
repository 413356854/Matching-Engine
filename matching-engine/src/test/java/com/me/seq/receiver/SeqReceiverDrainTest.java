package com.me.seq.receiver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.seq.aeron.SeqAeronConfig;
import com.me.seq.aeron.SeqAeronDriver;
import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.RawWalRecord;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalRecord;
import io.aeron.Aeron;
import io.aeron.Publication;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * offer 到 seq append stream 的帧，在 SeqReceiver 关闭后必须出现在 WAL 里。
 *
 * <p>覆盖两条路径：poll 线程在关闭前消费，或关闭时 {@code drain} 补写。
 */
class SeqReceiverDrainTest {

    private static final String CHANNEL = "aeron:ipc";
    private static final int ORDER_APPEND_STREAM_ID = 2001;
    private static final int ACCOUNT_APPEND_STREAM_ID = 2007;
    private static final int ADMIN_APPEND_STREAM_ID = 2008;
    private static final int QUERY_STREAM_ID = 2005;
    private static final int RESPONSE_STREAM_ID = 2006;

    @Test
    void persistsOfferedFrameAcrossClose(@TempDir Path dir) throws Exception {
        Path aeronDir = dir.resolve("aeron");
        Path walDir = dir.resolve("wal");

        try (SeqAeronDriver driver = SeqAeronDriver.launch(new SeqAeronConfig(
                aeronDir.toString(), 1024 * 1024, true, false))) {
            assertTrue(SeqAeronDriver.awaitReady(aeronDir.toString(), 10_000));
            try (Aeron aeron = Aeron.connect(new Aeron.Context()
                    .aeronDirectoryName(aeronDir.toString()))) {
                SeqReceiver receiver = new SeqReceiver(aeron, walDir, CHANNEL,
                        ORDER_APPEND_STREAM_ID, ACCOUNT_APPEND_STREAM_ID,
                        ADMIN_APPEND_STREAM_ID, QUERY_STREAM_ID, RESPONSE_STREAM_ID);
                receiver.start();
                Publication publication = aeron.addPublication(CHANNEL, ORDER_APPEND_STREAM_ID);
                try {
                    awaitConnected(publication);
                    byte[] frame = RawWalRecord.of(sampleRecord()).frame();
                    UnsafeBuffer buffer = new UnsafeBuffer(frame);
                    long result = offer(publication, buffer, frame.length);
                    assertTrue(result >= 0, "offer failed: " + result);
                } finally {
                    receiver.close();
                    publication.close();
                }
            }
        }

        // 重新打开 WAL：接收器已关闭，记录必须已经落盘并可被恢复扫描读到。
        try (SeqRecordStore store = new SeqRecordStore(walDir)) {
            assertEquals(1L, store.maxOpSeq(ModuleId.ORDER));
            assertEquals(1L, store.maxLinkSeq(ModuleId.ORDER, LinkType.FREEZE.id()));
        }
    }

    private static WalRecord sampleRecord() {
        return new WalRecord(
                ModuleId.ORDER.id(),
                RecordType.INPUT_APPLIED.id(),
                LinkType.FREEZE.id(),
                1L,
                1L,
                0,
                new KafkaInputRef(1, 0, 0L),
                List.of(new AeronWalOutput(2002, 1L, 0, 1, new byte[]{1, 2, 3})));
    }

    private static void awaitConnected(Publication publication) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!publication.isConnected() && System.nanoTime() < deadline) {
            Thread.sleep(1L);
        }
        assertTrue(publication.isConnected(), "publication did not connect to seq receiver");
    }

    private static long offer(Publication publication, UnsafeBuffer buffer, int length)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        long result = Publication.NOT_CONNECTED;
        while (System.nanoTime() < deadline) {
            result = publication.offer(buffer, 0, length);
            if (result >= 0) {
                return result;
            }
            Thread.sleep(1L);
        }
        return result;
    }
}
