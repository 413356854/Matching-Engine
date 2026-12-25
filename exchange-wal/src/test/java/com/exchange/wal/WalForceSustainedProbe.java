package com.exchange.wal;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * 独立持续压测探针（非 JUnit）：模拟当前 4 条 WAL Slot writer，固定时长持续
 * append+force，并按时间桶输出吞吐与 force 延迟，用于观察长跑退化（SSD 写缓存/热节流/空闲空间）。
 */
public final class WalForceSustainedProbe {

    private static final int PAYLOAD_BYTES = 52;

    public static void main(String[] args) throws Exception {
        int seconds = 120;
        int bucketSeconds = 5;
        int forceBatch = 8192;
        int messagesPerFile = 1_000_000;
        boolean keep = false;
        Path root = Path.of("data", "wal-sustained-probe");
        for (String arg : args) {
            if (arg.startsWith("--seconds=")) {
                seconds = Integer.parseInt(arg.substring("--seconds=".length()));
            } else if (arg.startsWith("--bucket=")) {
                bucketSeconds = Integer.parseInt(arg.substring("--bucket=".length()));
            } else if (arg.startsWith("--force-batch=")) {
                forceBatch = Integer.parseInt(arg.substring("--force-batch=".length()));
            } else if (arg.startsWith("--messages-per-file=")) {
                messagesPerFile = Integer.parseInt(arg.substring("--messages-per-file=".length()));
            } else if (arg.startsWith("--dir=")) {
                root = Path.of(arg.substring("--dir=".length()));
            } else if (arg.equals("--keep")) {
                keep = true;
            } else {
                throw new IllegalArgumentException("unknown argument: " + arg);
            }
        }
        Files.createDirectories(root);
        String stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS"));
        Path dir = root.resolve("run-" + stamp);
        Files.createDirectories(dir);
        System.out.printf(Locale.ROOT,
                "SUSTAINED_CONFIG java=%s dir=%s seconds=%d bucket=%d force_batch=%d "
                        + "messages_per_file=%d free_gib_before=%.2f%n",
                System.getProperty("java.version"), dir.toAbsolutePath(), seconds,
                bucketSeconds, forceBatch, messagesPerFile,
                Files.getFileStore(dir).getUsableSpace() / 1073741824.0);

        int workers = 4;
        MessageWalWriter[] writers = new MessageWalWriter[workers];
        MessageWalKind[] kinds = {MessageWalKind.ORDER, MessageWalKind.ORDER,
                MessageWalKind.ACCOUNT, MessageWalKind.ACCOUNT};
        int[] slots = {0, 1, 0, 1};
        try {
            for (int i = 0; i < workers; i++) {
                writers[i] = new MessageWalWriter(
                        dir, kinds[i], slots[i], messagesPerFile);
            }
            final int buckets = (seconds + bucketSeconds - 1) / bucketSeconds;
            final int batchSize = forceBatch;
            final int bucketSecs = bucketSeconds;
            long[][] recordsByBucket = new long[workers][buckets];
            long[][] forcesByBucket = new long[workers][buckets];
            long[][] forceNanosByBucket = new long[workers][buckets];
            long[][] maxForceByBucket = new long[workers][buckets];
            byte[] payload = new byte[PAYLOAD_BYTES];
            for (int i = 0; i < payload.length; i++) {
                payload[i] = (byte) (i * 17 + 3);
            }
            long[] endNanos = new long[1];
            long[] startNanos = new long[1];
            CountDownLatch ready = new CountDownLatch(workers);
            CountDownLatch start = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread[] threads = new Thread[workers];
            for (int w = 0; w < workers; w++) {
                final int index = w;
                threads[w] = new Thread(() -> {
                    try {
                        ready.countDown();
                        if (!start.await(60, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("start timeout");
                        }
                        MessageWalWriter writer = writers[index];
                        long seq = 0L;
                        long startNs = startNanos[0];
                        long endNs = endNanos[0];
                        long bucketNanos = bucketSecs * 1_000_000_000L;
                        while (System.nanoTime() < endNs) {
                            for (int i = 0; i < batchSize; i++) {
                                writer.append(++seq, payload);
                            }
                            long forceStart = System.nanoTime();
                            boolean forced = writer.forceIfDue(0L);
                            long forceEnd = System.nanoTime();
                            if (forced) {
                                long pure = writer.lastForceDurationNanos();
                                int bucket = (int) Math.min(
                                        buckets - 1, (forceEnd - startNs) / bucketNanos);
                                recordsByBucket[index][bucket] += batchSize;
                                forcesByBucket[index][bucket]++;
                                forceNanosByBucket[index][bucket] += pure;
                                maxForceByBucket[index][bucket] =
                                        Math.max(maxForceByBucket[index][bucket], pure);
                            }
                        }
                        writer.flush();
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    }
                }, "sustained-wal-" + w);
                threads[w].setDaemon(true);
                threads[w].start();
            }
            if (!ready.await(60, TimeUnit.SECONDS)) {
                throw new IllegalStateException("workers not ready");
            }
            startNanos[0] = System.nanoTime();
            endNanos[0] = startNanos[0] + seconds * 1_000_000_000L;
            start.countDown();
            for (Thread thread : threads) {
                thread.join(TimeUnit.SECONDS.toMillis(seconds + 120));
                if (thread.isAlive()) {
                    throw new IllegalStateException("worker alive: " + thread.getName());
                }
            }
            if (failure.get() != null) {
                throw new RuntimeException("sustained probe failed", failure.get());
            }
            for (MessageWalWriter writer : writers) {
                writer.close();
            }
            long totalRecords = 0L;
            long totalBytes = 0L;
            int fileCount = 0;
            for (int i = 0; i < workers; i++) {
                List<MessageWalFiles.FileRange> files =
                        MessageWalFiles.files(dir, kinds[i], slots[i]);
                fileCount += files.size();
                for (MessageWalFiles.FileRange range : files) {
                    totalBytes += Files.size(range.path());
                }
            }
            System.out.println("BUCKET elapsed_s records delta_records rec_per_s forces "
                    + "forces_per_s avg_force_ms max_force_ms");
            long prevRecords = 0L;
            for (int b = 0; b < buckets; b++) {
                long records = 0L;
                long forces = 0L;
                long forceNanos = 0L;
                long maxForce = 0L;
                for (int w = 0; w < workers; w++) {
                    records += recordsByBucket[w][b];
                    forces += forcesByBucket[w][b];
                    forceNanos += forceNanosByBucket[w][b];
                    maxForce = Math.max(maxForce, maxForceByBucket[w][b]);
                }
                totalRecords += records;
                double elapsed = Math.min(seconds, (b + 1) * (double) bucketSeconds);
                System.out.printf(Locale.ROOT,
                        "BUCKET t=%ds delta_records=%d rec_per_s=%.0f forces=%d "
                                + "forces_per_s=%.1f avg_force_ms=%.3f max_force_ms=%.3f%n",
                        (b + 1) * bucketSeconds, records,
                        records / (double) bucketSeconds, forces,
                        forces / (double) bucketSeconds,
                        forces == 0 ? 0.0 : forceNanos / 1_000_000.0 / forces,
                        maxForce / 1_000_000.0);
                System.out.flush();
            }
            long usableAfter = Files.getFileStore(dir).getUsableSpace();
            System.out.printf(Locale.ROOT,
                    "SUSTAINED_SUMMARY records=%d bytes=%d files=%d rec_per_s=%.0f "
                            + "mib_per_s=%.1f free_gib_after=%.2f%n",
                    totalRecords, totalBytes, fileCount,
                    totalRecords / (double) seconds,
                    totalBytes / (double) seconds / (1024.0 * 1024.0),
                    usableAfter / 1073741824.0);
        } finally {
            for (MessageWalWriter writer : writers) {
                try {
                    writer.close();
                } catch (Exception ignored) {
                    // best effort
                }
            }
            if (!keep) {
                deleteTree(dir);
            }
        }
    }

    private static void deleteTree(Path dir) {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException e) {
                    System.err.println("delete failed: " + path + ": " + e);
                }
            });
        } catch (IOException e) {
            System.err.println("walk failed: " + dir + ": " + e);
        }
    }
}
