package com.exchange.wal;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 独立基准：固定 1000 次 FileChannel.force(false)，四线程并行 A/B/C/D，各自写独立文件。
 *
 * <p>样本为一条 61 字节的 NEW_ORDER WAL 记录：
 * header 24 B + payload 33 B（orderId/userId/price/quantity 各 8 B + side 1 B）
 * + CRC32C 4 B。每批做 {@code batch} 次 write（每次写一条记录），然后做一次 force。</p>
 *
 * <p>每个批次规格固定执行 1000 次 force，四个线程同时开始、各自写自己的新文件：
 * {@code a-<batch>.bin}、{@code b-<batch>.bin}、{@code c-<batch>.bin}、{@code d-<batch>.bin}。
 * 每次运行创建独立 run 目录，测试后保留全部文件；不做预分配。</p>
 *
 * <p>报告中的数值为 A/B/C/D 四个线程的实测数据累加后除以 4 的平均值。</p>
 *
 * <p>该文件不是 JUnit 用例，不会在 mvn test 中自动执行。示例：</p>
 * <pre>
 * java -cp exchange-wal/target/test-classes;exchange-wal/target/classes \
 *      com.exchange.wal.FileChannelForceBenchmark --force-calls=1000
 * </pre>
 */
public final class FileChannelForceBenchmark {

    private static final int RECORD_BYTES = 61;
    private static final int DEFAULT_FORCE_CALLS = 1_000;
    private static final String[] LABELS = {"A", "B", "C", "D"};
    private static final String[] FILE_PREFIXES = {"a", "b", "c", "d"};
    private static final int[] BATCH_SIZES = {
            1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096
    };

    private record Scenario(
            int batch,
            String thread,
            int forceCalls,
            long recordsWritten,
            long bytesWritten,
            long forceTotalNanos,
            long writeTotalNanos,
            long wallNanos,
            long[] forceLatencies) {
    }

    public static void main(String[] args) throws Exception {
        int forceCalls = DEFAULT_FORCE_CALLS;
        int warmupForces = 1_000;
        Path dir = Path.of("data", "filechannel-force-bench");
        for (String arg : args) {
            if (arg.startsWith("--force-calls=")) {
                forceCalls = Integer.parseInt(arg.substring("--force-calls=".length()));
            } else if (arg.startsWith("--warmup=")) {
                warmupForces = Integer.parseInt(arg.substring("--warmup=".length()));
            } else if (arg.startsWith("--dir=")) {
                dir = Path.of(arg.substring("--dir=".length()));
            } else {
                throw new IllegalArgumentException("unknown argument: " + arg);
            }
        }
        if (forceCalls <= 0) {
            throw new IllegalArgumentException("force-calls must be > 0");
        }
        Files.createDirectories(dir);
        Path runDir = createRunDirectory(dir);

        System.out.printf(Locale.ROOT,
                "BENCH_CONFIG java=%s os=%s force_calls=%d record_bytes=%d threads=4 "
                        + "warmup_forces=%d dir=%s run_dir=%s%n",
                System.getProperty("java.version"), System.getProperty("os.name"),
                forceCalls, RECORD_BYTES, warmupForces,
                dir.toAbsolutePath(), runDir.toAbsolutePath());
        System.out.println("BENCH_FILES each batch uses its own new file set, written concurrently "
                + "by four threads: a-<N>.bin, b-<N>.bin, c-<N>.bin, d-<N>.bin");
        System.out.println("BENCH_AGGREGATE per-thread data will be averaged across A/B/C/D by thread=AVG rows");

        AtomicInteger threadNumber = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(LABELS.length, runnable -> {
            int number = threadNumber.incrementAndGet();
            String name = number <= FILE_PREFIXES.length
                    ? FILE_PREFIXES[number - 1]
                    : "bench-" + number;
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            return thread;
        });
        try {
            if (warmupForces > 0) {
                Path[] warmupFiles = new Path[LABELS.length];
                for (int i = 0; i < LABELS.length; i++) {
                    warmupFiles[i] = runDir.resolve("warmup-" + FILE_PREFIXES[i] + ".bin");
                }
                runGroup(executor, warmupFiles, LABELS, 1, warmupForces);
                for (Path file : warmupFiles) {
                    Files.deleteIfExists(file);
                }
            }

            System.out.println("BATCH,THREAD,FORCE_CALLS,RECORDS_WRITTEN,BYTES_WRITTEN,"
                    + "AVG_FORCE_MS,TOTAL_FORCE_MS,AVG_WRITE_MS_PER_BATCH,TOTAL_WRITE_MS,SCENARIO_MS,"
                    + "FORCE_MIN_MS,FORCE_P50_MS,FORCE_P99_MS,FORCE_MAX_MS");
            long overallStart = System.nanoTime();
            for (int batch : BATCH_SIZES) {
                Path[] files = new Path[LABELS.length];
                for (int i = 0; i < LABELS.length; i++) {
                    files[i] = runDir.resolve(FILE_PREFIXES[i] + "-" + batch + ".bin");
                }
                Scenario[] scenarios = runGroup(executor, files, LABELS, batch, forceCalls);
                for (Scenario scenario : scenarios) {
                    printRow(scenario);
                }
                printRow(aggregate(scenarios));
                System.out.flush();
            }
            long overallMs = (System.nanoTime() - overallStart) / 1_000_000L;
            System.out.printf(Locale.ROOT, "BENCH_DONE elapsed_ms=%d%n", overallMs);
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5L, TimeUnit.SECONDS);
        }
    }

    private static Scenario[] runGroup(
            ExecutorService executor,
            Path[] files,
            String[] labels,
            int batch,
            int forceCalls) throws Exception {
        if (files.length != labels.length) {
            throw new IllegalArgumentException("files/labels length mismatch");
        }
        List<FileChannel> channels = new ArrayList<>(files.length);
        try {
            for (Path file : files) {
                channels.add(FileChannel.open(
                        file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE));
            }
            CountDownLatch ready = new CountDownLatch(files.length);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Scenario>> futures = new ArrayList<>(files.length);
            for (int i = 0; i < files.length; i++) {
                final int index = i;
                futures.add(executor.submit(() -> runChannel(
                        channels.get(index), labels[index], batch, forceCalls, ready, start)));
            }
            boolean readyOk = ready.await(60L, TimeUnit.SECONDS);
            start.countDown();

            Throwable failure = readyOk
                    ? null
                    : new IllegalStateException("benchmark threads did not become ready");
            Scenario[] results = new Scenario[files.length];
            for (int i = 0; i < futures.size(); i++) {
                try {
                    results[i] = await(futures.get(i));
                } catch (Throwable t) {
                    if (failure == null) {
                        failure = t;
                    }
                }
            }
            if (failure != null) {
                if (failure instanceof Exception exception) {
                    throw exception;
                }
                throw new RuntimeException(failure);
            }
            long expectedBytes = (long) batch * forceCalls * RECORD_BYTES;
            for (int i = 0; i < channels.size(); i++) {
                if (channels.get(i).size() != expectedBytes) {
                    throw new IllegalStateException("unexpected file size for " + files[i]
                            + ": expected=" + expectedBytes
                            + " actual=" + channels.get(i).size());
                }
            }
            return results;
        } finally {
            for (FileChannel channel : channels) {
                try {
                    channel.close();
                } catch (Exception ignored) {
                    // best effort
                }
            }
        }
    }

    private static Scenario await(Future<Scenario> future) throws Exception {
        try {
            return future.get(15L, TimeUnit.MINUTES);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception exception) {
                throw exception;
            }
            throw new RuntimeException(cause);
        }
    }

    private static Scenario runChannel(
            FileChannel channel,
            String thread,
            int batch,
            int forceCalls,
            CountDownLatch ready,
            CountDownLatch start) throws Exception {
        ByteBuffer record = ByteBuffer.wrap(newOrderRecordSample());
        long[] latencies = new long[forceCalls];
        ready.countDown();
        if (!start.await(60L, TimeUnit.SECONDS)) {
            throw new IllegalStateException("benchmark start latch timed out");
        }
        long recordsWritten = 0L;
        long forceTotalNanos = 0L;
        long writeTotalNanos = 0L;
        long wallStart = System.nanoTime();
        for (int f = 0; f < forceCalls; f++) {
            long writeStart = System.nanoTime();
            for (int i = 0; i < batch; i++) {
                record.clear();
                writeFully(channel, record);
            }
            writeTotalNanos += System.nanoTime() - writeStart;

            long forceStart = System.nanoTime();
            channel.force(false);
            long forceNanos = System.nanoTime() - forceStart;
            latencies[f] = forceNanos;
            forceTotalNanos += forceNanos;
            recordsWritten += batch;
        }
        long wallNanos = System.nanoTime() - wallStart;
        long expectedBytes = recordsWritten * RECORD_BYTES;
        if (channel.size() != expectedBytes) {
            throw new IllegalStateException("unexpected file size after writes: expected="
                    + expectedBytes + " actual=" + channel.size());
        }
        return new Scenario(
                batch,
                thread,
                forceCalls,
                recordsWritten,
                expectedBytes,
                forceTotalNanos,
                writeTotalNanos,
                wallNanos,
                latencies);
    }

    private static Path createRunDirectory(Path root) throws Exception {
        Files.createDirectories(root);
        String stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS"));
        Path candidate = root.resolve("run-" + stamp);
        int suffix = 1;
        while (true) {
            try {
                return Files.createDirectory(candidate);
            } catch (FileAlreadyExistsException e) {
                candidate = root.resolve("run-" + stamp + "-" + suffix++);
            }
        }
    }

    /** 四个线程的数据逐项累加后除以 4；百分位使用四线程合并后的 force 样本计算。 */
    private static Scenario aggregate(Scenario[] scenarios) {
        int count = scenarios.length;
        long forceCalls = 0L;
        long recordsWritten = 0L;
        long bytesWritten = 0L;
        long forceTotalNanos = 0L;
        long writeTotalNanos = 0L;
        long wallNanos = 0L;
        int latencyCount = 0;
        for (Scenario scenario : scenarios) {
            forceCalls += scenario.forceCalls();
            recordsWritten += scenario.recordsWritten();
            bytesWritten += scenario.bytesWritten();
            forceTotalNanos += scenario.forceTotalNanos();
            writeTotalNanos += scenario.writeTotalNanos();
            wallNanos += scenario.wallNanos();
            latencyCount += scenario.forceLatencies().length;
        }
        long[] latencies = new long[latencyCount];
        int position = 0;
        for (Scenario scenario : scenarios) {
            long[] source = scenario.forceLatencies();
            System.arraycopy(source, 0, latencies, position, source.length);
            position += source.length;
        }
        return new Scenario(
                scenarios[0].batch(),
                "AVG",
                (int) (forceCalls / count),
                recordsWritten / count,
                bytesWritten / count,
                forceTotalNanos / count,
                writeTotalNanos / count,
                wallNanos / count,
                latencies);
    }

    private static void printRow(Scenario scenario) {
        long[] sorted = scenario.forceLatencies().clone();
        Arrays.sort(sorted);
        int measured = sorted.length;
        double avgForceMs = scenario.forceTotalNanos() / 1_000_000.0
                / Math.max(1, scenario.forceCalls());
        double avgWriteMsPerBatch = scenario.writeTotalNanos() / 1_000_000.0
                / Math.max(1, scenario.forceCalls());
        double minForceMs = measured == 0 ? 0.0 : sorted[0] / 1_000_000.0;
        double p50ForceMs = measured == 0 ? 0.0
                : sorted[Math.max(0, (int) Math.ceil(measured * 0.50) - 1)] / 1_000_000.0;
        double p99ForceMs = measured == 0 ? 0.0
                : sorted[Math.max(0, (int) Math.ceil(measured * 0.99) - 1)] / 1_000_000.0;
        double maxForceMs = measured == 0 ? 0.0 : sorted[measured - 1] / 1_000_000.0;
        System.out.printf(Locale.ROOT,
                "%d,%s,%d,%d,%d,%.4f,%.1f,%.4f,%.1f,%.1f,%.4f,%.4f,%.4f,%.4f%n",
                scenario.batch(),
                scenario.thread(),
                scenario.forceCalls(),
                scenario.recordsWritten(),
                scenario.bytesWritten(),
                avgForceMs,
                scenario.forceTotalNanos() / 1_000_000.0,
                avgWriteMsPerBatch,
                scenario.writeTotalNanos() / 1_000_000.0,
                scenario.wallNanos() / 1_000_000.0,
                minForceMs,
                p50ForceMs,
                p99ForceMs,
                maxForceMs);
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer) throws Exception {
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    private static byte[] newOrderRecordSample() {
        // 内容只需保持 61 字节结构，force 耗时与 payload 内容无关；这里填充真实 WAL header 片段，
        // 便于在日志/二进制对比时一眼识别出是 NEW_ORDER 记录样本。
        byte[] record = new byte[RECORD_BYTES];
        ByteBuffer buffer = ByteBuffer.wrap(record);
        buffer.putInt(WalFormat.MAGIC);
        buffer.putShort(WalFormat.FORMAT_VERSION);
        buffer.putInt(1);
        buffer.putLong(1L);
        buffer.putShort((short) 1);
        buffer.putInt(33);
        buffer.putLong(1L);
        buffer.putLong(100_001L);
        buffer.putLong(100L);
        buffer.putLong(1L);
        buffer.put((byte) 0);
        while (buffer.hasRemaining()) {
            buffer.put((byte) 0);
        }
        return record;
    }
}
