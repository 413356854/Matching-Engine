package com.exchange.wal;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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
import java.util.zip.CRC32C;

/**
 * 独立磁盘基准（非 JUnit）：原始 FileChannel 上 force(false)/force(true) 与文件预分配对比。
 *
 * <p>模拟 MessageWalWriter 的 64 KiB 写缓冲 + 每 B 条记录一次 force；可选在写入前把文件
 * 预分配到固定大小（避免写入过程中反复扩展 NTFS 文件）。</p>
 */
public final class RawFileForceCombinationBenchmark {

    private static final int PAYLOAD_BYTES = 52;
    private static final int RECORD_BYTES = PAYLOAD_BYTES + 28; // 24B header + 52B payload + 4B CRC
    private static final int WRITE_BUFFER_BYTES = 64 * 1024;

    private record Scenario(String name, int workers, int files, int forceBatch,
                            boolean forceMetaData, boolean preallocate, long preallocBytes) {
    }

    private record WorkerResult(long records, long bytes, long forces,
                                long forceTotalNanos, long[] latencies, long wallNanos) {
    }

    public static void main(String[] args) throws Exception {
        int seconds = 5;
        int warmupSeconds = 4;
        int passes = 2;
        Path root = Path.of("data", "raw-force-combo-bench");
        for (String arg : args) {
            if (arg.startsWith("--seconds=")) {
                seconds = Integer.parseInt(arg.substring("--seconds=".length()));
            } else if (arg.startsWith("--warmup-seconds=")) {
                warmupSeconds = Integer.parseInt(arg.substring("--warmup-seconds=".length()));
            } else if (arg.startsWith("--passes=")) {
                passes = Integer.parseInt(arg.substring("--passes=".length()));
            } else if (arg.startsWith("--dir=")) {
                root = Path.of(arg.substring("--dir=".length()));
            } else {
                throw new IllegalArgumentException("unknown argument: " + arg);
            }
        }
        Files.createDirectories(root);
        String stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS"));
        Path runDir = root.resolve("run-" + stamp);
        Files.createDirectories(runDir);
        long prealloc = 256L * 1024 * 1024;
        List<Scenario> scenarios = List.of(
                new Scenario("RAW-4F4T-b8192-grow-fFalse", 4, 4, 8192, false, false, 0),
                new Scenario("RAW-4F4T-b8192-grow-fTrue", 4, 4, 8192, true, false, 0),
                new Scenario("RAW-4F4T-b8192-prealloc-fFalse", 4, 4, 8192, false, true, prealloc),
                new Scenario("RAW-4F4T-b8192-prealloc-fTrue", 4, 4, 8192, true, true, prealloc),
                new Scenario("RAW-4F4T-b16384-grow-fFalse", 4, 4, 16384, false, false, 0),
                new Scenario("RAW-4F4T-b16384-prealloc-fFalse", 4, 4, 16384, false, true, prealloc),
                new Scenario("RAW-1F1T-b16384-grow-fFalse", 1, 1, 16384, false, false, 0));
        System.out.printf(Locale.ROOT,
                "RAW_BENCH_CONFIG java=%s os=%s record_bytes=%d root=%s seconds=%d "
                        + "warmup_seconds=%d passes=%d%n",
                System.getProperty("java.version"), System.getProperty("os.name"),
                RECORD_BYTES, root.toAbsolutePath(), seconds, warmupSeconds, passes);

        if (warmupSeconds > 0) {
            runScenario(runDir.resolve("warmup"), scenarios.get(0), warmupSeconds, true);
            System.out.println("RAW_BENCH_WARMUP_DONE");
        }
        for (int pass = 1; pass <= passes; pass++) {
            final int passNumber = pass;
            List<Scenario> order = new ArrayList<>(scenarios);
            if (pass % 2 == 0) {
                java.util.Collections.reverse(order);
            }
            for (Scenario scenario : order) {
                Path dir = runDir.resolve("p" + pass + "-" + scenario.name());
                ScenarioResult result = runScenario(dir, scenario, seconds, false);
                printResult(passNumber, scenario, result, seconds);
            }
        }
        System.out.println("RAW_BENCH_ALL_DONE dir=" + runDir.toAbsolutePath());
    }

    private record ScenarioResult(long records, long bytes, long forces,
                                  long forceTotalNanos, long[] latencies,
                                  long maxWallNanos, int workers) {
    }

    private static ScenarioResult runScenario(
            Path dir, Scenario scenario, int seconds, boolean warmup) throws Exception {
        if (Files.exists(dir)) {
            deleteTree(dir);
        }
        Files.createDirectories(dir);
        long usable = Files.getFileStore(dir).getUsableSpace();
        if (usable < 6L * 1024 * 1024 * 1024) {
            throw new IllegalStateException("disk free space below 6 GiB: " + usable);
        }
        List<FileChannel> channels = new ArrayList<>();
        try {
            PreallocatedFile[] files = new PreallocatedFile[scenario.files()];
            for (int i = 0; i < files.length; i++) {
                Path path = dir.resolve("wal-" + i + ".bin");
                if (scenario.preallocate()) {
                    try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "rw")) {
                        raf.setLength(scenario.preallocBytes());
                    }
                }
                FileChannel channel = FileChannel.open(path,
                        StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                channels.add(channel);
                files[i] = new PreallocatedFile(path, channel);
            }
            int workers = scenario.workers();
            long[] endNanos = new long[1];
            CountDownLatch ready = new CountDownLatch(workers);
            CountDownLatch start = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            WorkerResult[] results = new WorkerResult[workers];
            Thread[] threads = new Thread[workers];
            for (int w = 0; w < workers; w++) {
                final int workerIndex = w;
                threads[w] = new Thread(() -> {
                    try {
                        ready.countDown();
                        if (!start.await(60, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("start timeout");
                        }
                        List<FileChannel> mine = new ArrayList<>();
                        for (int f = 0; f < scenario.files(); f++) {
                            if (scenario.files() == workers || f == 0) {
                                // one file per worker when files == workers
                            }
                        }
                        if (scenario.files() == workers) {
                            mine.add(channels.get(workerIndex));
                        } else {
                            mine.addAll(channels);
                        }
                        results[workerIndex] = runWorker(
                                mine, scenario.forceBatch(), scenario.forceMetaData(),
                                endNanos[0]);
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    }
                }, "raw-bench-" + w);
                threads[w].setDaemon(true);
                threads[w].start();
            }
            if (!ready.await(60, TimeUnit.SECONDS)) {
                throw new IllegalStateException("workers not ready");
            }
            endNanos[0] = System.nanoTime() + seconds * 1_000_000_000L;
            start.countDown();
            for (Thread thread : threads) {
                thread.join(TimeUnit.SECONDS.toMillis(seconds + 60));
                if (thread.isAlive()) {
                    throw new IllegalStateException("worker alive: " + thread.getName());
                }
            }
            if (failure.get() != null) {
                throw new RuntimeException("scenario failed", failure.get());
            }
            long records = 0L;
            long forces = 0L;
            long forceTotal = 0L;
            long maxWall = 0L;
            int latencyTotal = 0;
            for (WorkerResult r : results) {
                records += r.records();
                forces += r.forces();
                forceTotal += r.forceTotalNanos();
                maxWall = Math.max(maxWall, r.wallNanos());
                latencyTotal += r.latencies().length;
            }
            long[] all = new long[latencyTotal];
            int pos = 0;
            for (WorkerResult r : results) {
                System.arraycopy(r.latencies(), 0, all, pos, r.latencies().length);
                pos += r.latencies().length;
            }
            ScenarioResult result = new ScenarioResult(
                    records, records * RECORD_BYTES, forces, forceTotal, all, maxWall, workers);
            if (warmup) {
                return result;
            }
            return result;
        } finally {
            for (FileChannel channel : channels) {
                try {
                    channel.close();
                } catch (Exception ignored) {
                    // best effort
                }
            }
            deleteTree(dir);
        }
    }

    private record PreallocatedFile(Path path, FileChannel channel) {
    }

    private static WorkerResult runWorker(
            List<FileChannel> channels, int forceBatch, boolean forceMetaData,
            long endNanos) throws Exception {
        ByteBuffer writeBuffer = ByteBuffer.allocate(WRITE_BUFFER_BYTES).order(ByteOrder.LITTLE_ENDIAN);
        byte[] header = new byte[24];
        ByteBuffer headerBuffer = ByteBuffer.wrap(header).order(ByteOrder.LITTLE_ENDIAN);
        byte[] crcBytes = new byte[4];
        ByteBuffer crcBuffer = ByteBuffer.wrap(crcBytes).order(ByteOrder.LITTLE_ENDIAN);
        byte[] payload = new byte[PAYLOAD_BYTES];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i + 1);
        }
        CRC32C crc = new CRC32C();
        long[] latencies = new long[1024];
        int latencyCount = 0;
        long records = 0L;
        long forces = 0L;
        long forceTotal = 0L;
        long wallStart = System.nanoTime();
        int fileIndex = 0;
        FileChannel channel = channels.get(0);
        while (System.nanoTime() < endNanos) {
            for (int i = 0; i < forceBatch; i++) {
                int recordLength = RECORD_BYTES;
                if (writeBuffer.remaining() < recordLength) {
                    flush(writeBuffer, channel);
                }
                headerBuffer.clear();
                headerBuffer.putInt(0x57414C31)
                        .putShort((short) 1)
                        .putInt(0)
                        .putLong(records + 1L)
                        .putShort((short) 1)
                        .putInt(PAYLOAD_BYTES);
                crc.reset();
                crc.update(header, 0, 24);
                crc.update(payload, 0, PAYLOAD_BYTES);
                crcBuffer.clear();
                crcBuffer.putInt((int) crc.getValue());
                writeBuffer.put(header, 0, 24);
                writeBuffer.put(payload, 0, PAYLOAD_BYTES);
                writeBuffer.put(crcBytes, 0, 4);
                records++;
            }
            flush(writeBuffer, channel);
            long forceStart = System.nanoTime();
            channel.force(forceMetaData);
            long forceElapsed = System.nanoTime() - forceStart;
            forces++;
            forceTotal += forceElapsed;
            if (latencyCount == latencies.length) {
                latencies = Arrays.copyOf(latencies, latencies.length * 2);
            }
            latencies[latencyCount++] = forceElapsed;
        }
        long wallNanos = System.nanoTime() - wallStart;
        flush(writeBuffer, channel);
        return new WorkerResult(records, records * RECORD_BYTES, forces, forceTotal,
                Arrays.copyOf(latencies, latencyCount), wallNanos);
    }

    private static void flush(ByteBuffer buffer, FileChannel channel) throws IOException {
        buffer.flip();
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
        buffer.clear();
    }

    private static void printResult(int pass, Scenario scenario, ScenarioResult r, int seconds) {
        long[] sorted = r.latencies().clone();
        Arrays.sort(sorted);
        double avgForceMs = r.forces() == 0 ? 0.0 : r.forceTotalNanos() / 1_000_000.0 / r.forces();
        double p50 = percentileMs(sorted, 0.50);
        double p99 = percentileMs(sorted, 0.99);
        double max = sorted.length == 0 ? 0.0 : sorted[sorted.length - 1] / 1_000_000.0;
        double recPerSec = r.records() / (double) seconds;
        double mibPerSec = r.bytes() / (double) seconds / (1024.0 * 1024.0);
        double forceBusyPct = r.workers() == 0 || r.maxWallNanos() == 0 ? 0.0
                : r.forceTotalNanos() / ((double) r.maxWallNanos() * r.workers()) * 100.0;
        System.out.printf(Locale.ROOT,
                "RAW_SCENARIO pass=%d name=%s workers=%d files=%d force_batch=%d force_meta=%s "
                        + "prealloc=%s records=%d rec_per_s=%.0f mib_per_s=%.1f forces=%d "
                        + "forces_per_s=%.1f avg_force_ms=%.4f p50_ms=%.4f p99_ms=%.4f max_ms=%.4f "
                        + "force_busy_pct=%.2f%n",
                pass, scenario.name(), scenario.workers(), scenario.files(),
                scenario.forceBatch(), scenario.forceMetaData(), scenario.preallocate(),
                r.records(), recPerSec, mibPerSec, r.forces(), r.forces() / (double) seconds,
                avgForceMs, p50, p99, max, forceBusyPct);
        System.out.flush();
    }

    private static double percentileMs(long[] sorted, double p) {
        if (sorted.length == 0) {
            return 0.0;
        }
        int idx = Math.max(0, (int) Math.ceil(sorted.length * p) - 1);
        return sorted[Math.min(idx, sorted.length - 1)] / 1_000_000.0;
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
