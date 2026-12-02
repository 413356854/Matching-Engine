package com.me.seq.receiver;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalRecord;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 手工写盘吞吐测试：直接调用生产代码 {@link SeqRecordStore#appendBatch}，
 * 每批 N 条记录 + 一次 {@code force(false)}，持续指定秒数。
 *
 * <p>默认跳过。运行示例：
 * <pre>
 * mvn -q -Dtest=SeqWriteThroughputTest -Dseq.write.bench=true \
 *     -Dseq.write.batch=64 -Dseq.write.seconds=10 test
 * </pre>
 * 可用参数：{@code seq.write.batch}（默认 64）、{@code seq.write.payload}
 * （每条 Aeron payload 字节，默认 128KiB）、{@code seq.write.warmup}、
 * {@code seq.write.max.bytes}（防止写满磁盘，默认 4GiB）。
 */
class SeqWriteThroughputTest {

    @TempDir
    Path dir;

    @Test
    void batchAppendThroughput() throws Exception {
        assumeTrue(Boolean.getBoolean("seq.write.bench"), "manual seq write benchmark");

        int batchSize = Integer.getInteger("seq.write.batch", 64);
        int payloadBytes = Integer.getInteger("seq.write.payload", 128 * 1024);
        int warmupSeconds = Integer.getInteger("seq.write.warmup", 1);
        int seconds = Integer.getInteger("seq.write.seconds", 10);
        long maxBytes = Long.getLong("seq.write.max.bytes", 4L * 1024 * 1024 * 1024);

        byte[] payload = new byte[payloadBytes];
        long[] seq = {1L};

        try (SeqRecordStore store = new SeqRecordStore(dir, Set.of(ModuleId.ORDER))) {
            run(store, payload, batchSize, seq, TimeUnit.SECONDS.toNanos(warmupSeconds),
                    maxBytes, null);

            long bytesBefore = logBytes();
            List<Long> latencies = new ArrayList<>();
            long started = System.nanoTime();
            long batches = run(store, payload, batchSize, seq, TimeUnit.SECONDS.toNanos(seconds),
                    maxBytes, latencies);
            long elapsedNanos = System.nanoTime() - started;
            long bytesAfter = logBytes();
            long records = batches * batchSize;
            double elapsedSeconds = elapsedNanos / 1e9;

            System.out.printf(Locale.ROOT, "%n=== seq write bench: batch=%d payload=%dB "
                            + "seconds=%d warmup=%ds ===%n",
                    batchSize, payloadBytes, seconds, warmupSeconds);
            System.out.printf(Locale.ROOT, "elapsed=%.3fs batches=%d records=%d bytes=%d "
                            + "records/s=%.1f batches/s=%.1f MiB/s=%.1f%n",
                    elapsedSeconds, batches, records, bytesAfter - bytesBefore,
                    records / elapsedSeconds, batches / elapsedSeconds,
                    (bytesAfter - bytesBefore) / 1024.0 / 1024.0 / elapsedSeconds);
            printLatency("appendBatch", latencies);
        }
    }

    private long logBytes() throws IOException {
        try (Stream<Path> stream = Files.list(dir)) {
            long total = 0L;
            for (Path path : stream.toList()) {
                if (path.getFileName().toString().endsWith(".log")) {
                    total += Files.size(path);
                }
            }
            return total;
        }
    }

    private long run(SeqRecordStore store, byte[] payload, int batchSize, long[] seq,
                     long durationNanos, long maxBytes, List<Long> latencies)
            throws IOException {
        long deadline = System.nanoTime() + durationNanos;
        long batches = 0L;
        while (System.nanoTime() < deadline) {
            List<WalRecord> records = new ArrayList<>(batchSize);
            for (int index = 0; index < batchSize; index++) {
                long linkSeq = seq[0]++;
                records.add(new WalRecord(
                        ModuleId.ORDER.id(),
                        RecordType.INPUT_APPLIED.id(),
                        LinkType.FREEZE.id(),
                        0,
                        linkSeq,
                        linkSeq,
                        0,
                        new KafkaInputRef(123, 2, linkSeq),
                        0,
                        List.of(new AeronWalOutput(2002, linkSeq, 0, 1, payload))));
            }
            long started = System.nanoTime();
            store.appendBatch(records);
            store.forcePending();
            if (latencies != null) {
                latencies.add(System.nanoTime() - started);
            }
            batches++;
            if ((batches & 15L) == 0L && logBytes() > maxBytes) {
                break;
            }
        }
        return batches;
    }

    private static void printLatency(String name, List<Long> latencies) {
        if (latencies.isEmpty()) {
            return;
        }
        List<Long> sorted = new ArrayList<>(latencies);
        Collections.sort(sorted);
        System.out.printf(Locale.ROOT, "%s latency: count=%d p50=%.3fms p99=%.3fms max=%.3fms%n",
                name, sorted.size(), percentile(sorted, 0.50) / 1e6,
                percentile(sorted, 0.99) / 1e6, sorted.get(sorted.size() - 1) / 1e6);
    }

    private static long percentile(List<Long> sorted, double percentile) {
        int index = (int) Math.ceil(percentile * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(index, sorted.size() - 1)));
    }
}
