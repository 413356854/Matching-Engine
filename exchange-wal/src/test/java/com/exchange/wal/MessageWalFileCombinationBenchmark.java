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
 * 独立磁盘基准（非 JUnit）：用真实 {@link MessageWalWriter} 比较不同 WAL 文件组合/force 批大小。
 *
 * <p>每个场景在固定墙钟时间内让每个 writer 线程尽可能快地执行
 * {@code append(forceBatch 条) + force(false)}（write-only 场景不强制 force），
 * 统计聚合写入记录数/字节数、force 次数、force 延迟分布及 force 占线程墙钟比例。
 * 所有文件写入独立 run 目录，场景结束后默认删除以控制磁盘占用。</p>
 *
 * <pre>
 * java -cp exchange-wal/target/test-classes;exchange-wal/target/classes;... \
 *      com.exchange.wal.MessageWalFileCombinationBenchmark --seconds=5 --passes=2
 * </pre>
 */
public final class MessageWalFileCombinationBenchmark {

    private static final int PAYLOAD_BYTES = 52; // 24B header + 52B payload + 4B CRC = 80B/record

    private record FileSpec(MessageWalKind kind, int slot) {
    }

    private record Scenario(
            String name,
            List<List<FileSpec>> workerFiles,
            int forceBatch,
            boolean force,
            int messagesPerFile) {

        int workers() {
            return workerFiles.size();
        }

        int files() {
            return workerFiles.stream().mapToInt(List::size).sum();
        }
    }

    private record WorkerResult(
            long records,
            long bytes,
            long forces,
            long forceTotalNanos,
            long forceIfDueTotalNanos,
            long[] forceLatencies,
            long wallNanos,
            int fileCount) {
    }

    public static void main(String[] args) throws Exception {
        int seconds = 5;
        int warmupSeconds = 2;
        int passes = 2;
        boolean keepFiles = false;
        String only = null;
        Path root = Path.of("data", "wal-file-combo-bench");
        for (String arg : args) {
            if (arg.startsWith("--seconds=")) {
                seconds = Integer.parseInt(arg.substring("--seconds=".length()));
            } else if (arg.startsWith("--warmup-seconds=")) {
                warmupSeconds = Integer.parseInt(arg.substring("--warmup-seconds=".length()));
            } else if (arg.startsWith("--passes=")) {
                passes = Integer.parseInt(arg.substring("--passes=".length()));
            } else if (arg.startsWith("--only=")) {
                only = arg.substring("--only=".length());
            } else if (arg.startsWith("--dir=")) {
                root = Path.of(arg.substring("--dir=".length()));
            } else if (arg.equals("--keep")) {
                keepFiles = true;
            } else {
                throw new IllegalArgumentException("unknown argument: " + arg);
            }
        }
        if (seconds <= 0 || passes <= 0) {
            throw new IllegalArgumentException("seconds/passes must be > 0");
        }
        Files.createDirectories(root);
        String stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS"));
        Path runDir = root.resolve("run-" + stamp);
        Files.createDirectories(runDir);
        System.out.printf(Locale.ROOT,
                "BENCH_CONFIG java=%s os=%s payload_bytes=%d record_bytes=%d root=%s "
                        + "seconds=%d warmup_seconds=%d passes=%d keep=%s%n",
                System.getProperty("java.version"), System.getProperty("os.name"),
                PAYLOAD_BYTES, PAYLOAD_BYTES + 28, root.toAbsolutePath(),
                seconds, warmupSeconds, passes, keepFiles);

        List<Scenario> scenarios = scenarios();
        if (only != null && !only.isBlank()) {
            String[] tokens = only.split(",");
            List<Scenario> filtered = new ArrayList<>();
            for (Scenario scenario : scenarios) {
                for (String token : tokens) {
                    if (scenario.name().contains(token.trim())) {
                        filtered.add(scenario);
                        break;
                    }
                }
            }
            scenarios = filtered;
        }
        if (warmupSeconds > 0) {
            Scenario warmup = scenarios.get(0);
            runScenario(runDir.resolve("warmup"), "warmup", warmup, warmupSeconds,
                    true, true);
            System.out.println("BENCH_WARMUP_DONE");
        }

        for (int pass = 1; pass <= passes; pass++) {
            final int passNumber = pass;
            final int scenarioSeconds = seconds;
            boolean reverse = pass % 2 == 0;
            List<Scenario> order = new ArrayList<>(scenarios);
            if (reverse) {
                java.util.Collections.reverse(order);
            }
            for (Scenario scenario : order) {
                String dirName = "p" + pass + "-" + scenario.name();
                runScenario(runDir.resolve(dirName), scenario.name(), scenario,
                        seconds, !keepFiles, false).ifPresent(result ->
                        printResult(passNumber, scenario, result, scenarioSeconds));
            }
        }
        System.out.println("BENCH_ALL_DONE dir=" + runDir.toAbsolutePath());
    }

    private static List<Scenario> scenarios() {
        List<Scenario> list = new ArrayList<>();
        int roll1m = 1_000_000;
        for (int batch : new int[] {1024, 2048, 4096, 8192, 16384}) {
            list.add(new Scenario("4F4T-b" + batch + "-roll1m",
                    fourFiles(), batch, true, roll1m));
        }
        for (int batch : new int[] {32768, 65536}) {
            list.add(new Scenario("4F4T-b" + batch + "-roll1m",
                    fourFiles(), batch, true, roll1m));
        }
        for (int batch : new int[] {1024, 2048, 4096, 8192, 16384}) {
            list.add(new Scenario("2F2T-b" + batch + "-roll1m",
                    twoFiles(), batch, true, roll1m));
        }
        for (int batch : new int[] {1024, 4096, 8192, 16384, 32768}) {
            list.add(new Scenario("1F1T-b" + batch + "-roll1m",
                    oneFile(), batch, true, roll1m));
        }
        list.add(new Scenario("4F1T-b1024-roll1m",
                List.of(flatten(fourFiles())), 1024, true, roll1m));
        list.add(new Scenario("8F8T-b1024-roll1m",
                eightFiles(), 1024, true, roll1m));
        list.add(new Scenario("8F8T-b2048-roll1m",
                eightFiles(), 2048, true, roll1m));
        for (int batch : new int[] {4096, 8192}) {
            list.add(new Scenario("8F8T-b" + batch + "-roll1m",
                    eightFiles(), batch, true, roll1m));
        }
        list.add(new Scenario("4F4T-b1024-roll5m",
                fourFiles(), 1024, true, 5_000_000));
        list.add(new Scenario("4F4T-b1024-roll10m",
                fourFiles(), 1024, true, 10_000_000));
        list.add(new Scenario("4F4T-b8192-roll5m",
                fourFiles(), 8192, true, 5_000_000));
        list.add(new Scenario("4F4T-b16384-roll5m",
                fourFiles(), 16384, true, 5_000_000));
        list.add(new Scenario("WRITE-ONLY-4F4T",
                fourFiles(), 1, false, 1_000_000_000));
        list.add(new Scenario("WRITE-ONLY-1F1T",
                oneFile(), 1, false, 1_000_000_000));
        return list;
    }

    private static List<List<FileSpec>> fourFiles() {
        return List.of(
                List.of(new FileSpec(MessageWalKind.ORDER, 0)),
                List.of(new FileSpec(MessageWalKind.ORDER, 1)),
                List.of(new FileSpec(MessageWalKind.ACCOUNT, 0)),
                List.of(new FileSpec(MessageWalKind.ACCOUNT, 1)));
    }

    private static List<List<FileSpec>> twoFiles() {
        return List.of(
                List.of(new FileSpec(MessageWalKind.ORDER, 0)),
                List.of(new FileSpec(MessageWalKind.ACCOUNT, 0)));
    }

    private static List<List<FileSpec>> oneFile() {
        return List.of(List.of(new FileSpec(MessageWalKind.ORDER, 0)));
    }

    private static List<List<FileSpec>> eightFiles() {
        List<List<FileSpec>> files = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            files.add(List.of(new FileSpec(MessageWalKind.ORDER, i)));
        }
        for (int i = 0; i < 4; i++) {
            files.add(List.of(new FileSpec(MessageWalKind.ACCOUNT, i)));
        }
        return files;
    }

    private static List<FileSpec> flatten(List<List<FileSpec>> groups) {
        List<FileSpec> all = new ArrayList<>();
        for (List<FileSpec> group : groups) {
            all.addAll(group);
        }
        return all;
    }

    private static java.util.Optional<Aggregate> runScenario(
            Path scenarioDir, String name, Scenario scenario,
            int seconds, boolean deleteFiles, boolean warmup) throws Exception {
        if (Files.exists(scenarioDir)) {
            deleteTree(scenarioDir);
        }
        Files.createDirectories(scenarioDir);
        long usable = Files.getFileStore(scenarioDir).getUsableSpace();
        if (usable < 6L * 1024 * 1024 * 1024) {
            throw new IllegalStateException("disk free space below 6 GiB: " + usable);
        }
        List<MessageWalWriter> allWriters = new ArrayList<>();
        List<List<MessageWalWriter>> workerWriters = new ArrayList<>();
        try {
            for (List<FileSpec> specs : scenario.workerFiles()) {
                List<MessageWalWriter> writers = new ArrayList<>();
                for (int i = 0; i < specs.size(); i++) {
                    FileSpec spec = specs.get(i);
                    MessageWalWriter writer = new MessageWalWriter(
                            scenarioDir, spec.kind(), spec.slot(), scenario.messagesPerFile());
                    allWriters.add(writer);
                    writers.add(writer);
                }
                workerWriters.add(writers);
            }
            int workers = workerWriters.size();
            byte[] payload = new byte[PAYLOAD_BYTES];
            for (int i = 0; i < payload.length; i++) {
                payload[i] = (byte) (i * 31 + 7);
            }
            CountDownLatch ready = new CountDownLatch(workers);
            CountDownLatch start = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            long[] endNanos = new long[1];
            long durationNanos = seconds * 1_000_000_000L;
            Thread[] threads = new Thread[workers];
            WorkerResult[] results = new WorkerResult[workers];
            for (int i = 0; i < workers; i++) {
                final int index = i;
                final List<MessageWalWriter> writers = workerWriters.get(i);
                threads[i] = new Thread(() -> {
                    try {
                        ready.countDown();
                        if (!start.await(60, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("start latch timeout");
                        }
                        results[index] = runWorker(
                                writers, scenario.forceBatch(), scenario.force(),
                                payload, endNanos[0]);
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    }
                }, "wal-bench-" + i);
                threads[i].setDaemon(true);
                threads[i].start();
            }
            if (!ready.await(60, TimeUnit.SECONDS)) {
                throw new IllegalStateException("workers not ready");
            }
            endNanos[0] = System.nanoTime() + durationNanos;
            start.countDown();
            for (Thread thread : threads) {
                thread.join(TimeUnit.SECONDS.toMillis(seconds + 60));
                if (thread.isAlive()) {
                    throw new IllegalStateException("worker did not finish: " + thread.getName());
                }
            }
            if (failure.get() != null) {
                throw new RuntimeException("scenario failed: " + name, failure.get());
            }
            for (MessageWalWriter writer : allWriters) {
                writer.close();
            }
            long totalBytes = 0L;
            int fileCount = 0;
            List<List<FileSpec>> workerSerialFiles = new ArrayList<>();
            for (List<FileSpec> group : scenario.workerFiles()) {
                // Flatten unique (kind,slot) pairs to count files once.
                for (FileSpec spec : group) {
                    List<MessageWalFiles.FileRange> files = MessageWalFiles.files(
                            scenarioDir, spec.kind(), spec.slot());
                    for (MessageWalFiles.FileRange range : files) {
                        totalBytes += Files.size(range.path());
                        fileCount++;
                    }
                }
            }
            Aggregate aggregate = Aggregate.from(results, totalBytes, fileCount, seconds);
            if (!warmup) {
                return java.util.Optional.of(aggregate);
            }
            return java.util.Optional.empty();
        } finally {
            for (MessageWalWriter writer : allWriters) {
                try {
                    writer.close();
                } catch (Exception ignored) {
                    // best effort
                }
            }
            if (deleteFiles) {
                deleteTree(scenarioDir);
            }
        }
    }

    private static WorkerResult runWorker(
            List<MessageWalWriter> writers, int forceBatch, boolean force,
            byte[] payload, long endNanos) {
        long[] latencies = new long[1024];
        int latencyCount = 0;
        long records = 0L;
        long forceTotalNanos = 0L;
        long forceIfDueTotalNanos = 0L;
        long forces = 0L;
        long[] sequences = new long[writers.size()];
        Arrays.fill(sequences, 0L);
        long wallStart = System.nanoTime();
        if (!force) {
            int index = 0;
            while (System.nanoTime() < endNanos) {
                for (int w = 0; w < writers.size(); w++) {
                    long seq = ++sequences[w];
                    writers.get(w).append(seq, payload);
                    records++;
                }
                index++;
            }
        } else {
            while (System.nanoTime() < endNanos) {
                for (int w = 0; w < writers.size(); w++) {
                    MessageWalWriter writer = writers.get(w);
                    for (int i = 0; i < forceBatch; i++) {
                        writer.append(++sequences[w], payload);
                        records++;
                    }
                    long forceStart = System.nanoTime();
                    boolean forced = writer.forceIfDue(0L);
                    long forceElapsed = System.nanoTime() - forceStart;
                    forceIfDueTotalNanos += forceElapsed;
                    if (forced) {
                        forces++;
                        long pureForce = writer.lastForceDurationNanos();
                        forceTotalNanos += pureForce;
                        if (latencyCount == latencies.length) {
                            latencies = Arrays.copyOf(latencies, latencies.length * 2);
                        }
                        latencies[latencyCount++] = pureForce;
                    }
                }
            }
        }
        long wallNanos = System.nanoTime() - wallStart;
        for (MessageWalWriter writer : writers) {
            writer.flush();
        }
        long bytes = records * (PAYLOAD_BYTES + 28L);
        return new WorkerResult(records, bytes, forces, forceTotalNanos,
                forceIfDueTotalNanos, Arrays.copyOf(latencies, latencyCount),
                wallNanos, writers.size());
    }

    private record Aggregate(
            long records,
            long bytes,
            long forces,
            long forceTotalNanos,
            long forceIfDueTotalNanos,
            long[] forceLatencies,
            long maxWallNanos,
            int fileCount,
            int workers) {

        static Aggregate from(WorkerResult[] results, long totalBytes, int fileCount, int seconds) {
            long records = 0L;
            long forces = 0L;
            long forceTotal = 0L;
            long forceIfDueTotal = 0L;
            long maxWall = 0L;
            int latencyTotal = 0;
            for (WorkerResult r : results) {
                records += r.records();
                forces += r.forces();
                forceTotal += r.forceTotalNanos();
                forceIfDueTotal += r.forceIfDueTotalNanos();
                maxWall = Math.max(maxWall, r.wallNanos());
                latencyTotal += r.forceLatencies().length;
            }
            long[] all = new long[latencyTotal];
            int pos = 0;
            for (WorkerResult r : results) {
                System.arraycopy(r.forceLatencies(), 0, all, pos, r.forceLatencies().length);
                pos += r.forceLatencies().length;
            }
            return new Aggregate(records, totalBytes, forces, forceTotal,
                    forceIfDueTotal, all, maxWall, fileCount, results.length);
        }
    }

    private static void printResult(int pass, Scenario scenario, Aggregate a, int seconds) {
        long[] sorted = a.forceLatencies().clone();
        Arrays.sort(sorted);
        double avgForceMs = a.forces() == 0 ? 0.0
                : a.forceTotalNanos() / 1_000_000.0 / a.forces();
        double p50 = percentileMs(sorted, 0.50);
        double p99 = percentileMs(sorted, 0.99);
        double max = sorted.length == 0 ? 0.0 : sorted[sorted.length - 1] / 1_000_000.0;
        double recPerSec = a.records() / (double) seconds;
        double mbPerSec = a.bytes() / (double) seconds / (1024.0 * 1024.0);
        double forceBusyPct = a.workers() == 0 || a.maxWallNanos() == 0 ? 0.0
                : a.forceTotalNanos() / ((double) a.maxWallNanos() * a.workers()) * 100.0;
        double avgForceIfDueMs = a.forces() == 0 ? 0.0
                : a.forceIfDueTotalNanos() / 1_000_000.0 / a.forces();
        System.out.printf(Locale.ROOT,
                "SCENARIO_RESULT pass=%d name=%s workers=%d files=%d force_batch=%d roll=%d "
                        + "force=%s seconds=%d records=%d bytes=%d rec_per_s=%.0f mib_per_s=%.1f "
                        + "forces=%d forces_per_s=%.1f avg_force_ms=%.4f p50_ms=%.4f p99_ms=%.4f "
                        + "max_ms=%.4f force_busy_pct=%.2f force_if_due_avg_ms=%.4f files_written=%d%n",
                pass, scenario.name(), scenario.workers(), scenario.files(),
                scenario.forceBatch(), scenario.messagesPerFile(), scenario.force(),
                seconds, a.records(), a.bytes(), recPerSec, mbPerSec,
                a.forces(), a.forces() / (double) seconds, avgForceMs, p50, p99,
                max, forceBusyPct, avgForceIfDueMs, a.fileCount());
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
