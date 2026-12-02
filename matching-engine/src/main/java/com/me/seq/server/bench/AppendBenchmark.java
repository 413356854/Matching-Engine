package com.me.seq.server.bench;

import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.KafkaWalOutput;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalRecord;
import com.me.seq.server.WalConfig;
import com.me.seq.server.WalStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * 直接压 WalStore（不经 Aeron）：测量组提交吞吐与完成延迟。
 *
 * <pre>
 * mvn -q -f seq/pom.xml -pl seq-server -am package
 * java -cp seq/seq-server/target/classes;seq/seq-protocol/target/classes;<deps> \
 *      com.me.seq.server.bench.AppendBenchmark 200000 256
 * </pre>
 */
public final class AppendBenchmark {

    private AppendBenchmark() {
    }

    public static void main(String[] args) throws Exception {
        int records = args.length > 0 ? Integer.parseInt(args[0]) : 200_000;
        int payloadBytes = args.length > 1 ? Integer.parseInt(args[1]) : 256;
        int window = args.length > 2 ? Integer.parseInt(args[2]) : 1024;
        boolean fsync = args.length > 3 && Boolean.parseBoolean(args[3]);
        int flushBytes = args.length > 4 ? Integer.parseInt(args[4]) : 0;
        long flushIntervalMicros = args.length > 5 ? Long.parseLong(args[5]) : 0;
        Path dir = Files.createTempDirectory("seq-bench-");
        WalConfig config = new WalConfig(1000, 1 << 20, flushIntervalMicros,
                flushBytes, 1 << 16, fsync);
        WalStore store = new WalStore(dir, config);
        store.openAll(List.of(ModuleId.ORDER));

        long[] latency = new long[records];
        ArrayDeque<CompletableFuture<?>> inFlight = new ArrayDeque<>(window);
        long start = System.nanoTime();
        for (int i = 0; i < records; i++) {
            int index = i;
            long t0 = System.nanoTime();
            CompletableFuture<?> future = store.append(record(i + 1, payloadBytes))
                    .thenApply(result -> {
                        latency[index] = System.nanoTime() - t0;
                        if (!result.ok()) {
                            throw new IllegalStateException("append failed: " + result.status()
                                    + " opSeq=" + result.opSeq());
                        }
                        return result;
                    });
            inFlight.addLast(future);
            if (inFlight.size() >= window) {
                inFlight.removeFirst().join();
            }
        }
        while (!inFlight.isEmpty()) {
            inFlight.removeFirst().join();
        }
        long elapsed = System.nanoTime() - start;
        Arrays.sort(latency);

        double seconds = elapsed / 1_000_000_000.0;
        System.out.printf(
                "records=%d payload=%dB window=%d fsync=%s flushBytes=%d "
                        + "elapsed=%.3fs throughput=%.0f/s "
                        + "p50=%.2fms p99=%.2fms max=%.2fms dir=%s%n",
                records, payloadBytes, window, fsync, flushBytes,
                seconds, records / seconds,
                latency[records / 2] / 1_000_000.0,
                latency[(int) (records * 0.99)] / 1_000_000.0,
                latency[records - 1] / 1_000_000.0,
                dir);
        store.close();
    }

    private static WalRecord record(long opSeq, int payloadBytes) {
        byte[] payload = new byte[payloadBytes];
        Arrays.fill(payload, (byte) 7);
        return new WalRecord(
                ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), 0, 0,
                opSeq, 0, 1,
                new KafkaInputRef(1, 0, opSeq),
                0,
                List.of(new KafkaWalOutput(2, 0, 0, List.of(), new byte[]{1}, payload)));
    }
}
