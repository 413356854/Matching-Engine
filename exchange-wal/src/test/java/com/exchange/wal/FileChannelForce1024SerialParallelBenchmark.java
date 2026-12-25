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
 * 1024 记录/force 的串行 vs 四线程并行对比基准。
 *
 * <p>每个组都完成 4 × 1000 次 force，每次 force 前先做 1024 次 write（每条记录 61 B）。</p>
 * <ul>
 *   <li>串行组：4 个 1000-force 子任务依次执行，每个子任务使用独立文件
 *       {@code serial-a-1024.bin} ~ {@code serial-d-1024.bin}，累计总耗时 = 4 个子任务耗时之和。</li>
 *   <li>并行组：4 个线程 A/B/C/D 同时执行 1000 次 force，各自使用独立文件
 *       {@code a-1024.bin} ~ {@code d-1024.bin}，总耗时 = 四线程全部完成的墙钟耗时。</li>
 * </ul>
 *
 * <p>每 1000 条记录耗时 = 累计总耗时 ÷ 1024 ÷ 4，即总耗时 ÷ (4,096,000 ÷ 1000)。</p>
 *
 * <p>该文件不是 JUnit 用例，不会在 mvn test 中自动执行。</p>
 */
public final class FileChannelForce1024SerialParallelBenchmark {

    private static final int BATCH = 1024;
    private static final int CHUNKS = 4;
    private static final int RECORD_BYTES = 61;
    private static final int DEFAULT_FORCE_CALLS = 1_000;
    private static final String[] LABELS = {"A", "B", "C", "D"};
    private static final String[] PREFIXES = {"a", "b", "c", "d"};

    private record ChunkTiming(
            int forceCalls,
            long recordsWritten,
            long bytesWritten,
            long forceTotalNanos,
            long writeTotalNanos,
            long wallNanos) {
    }

    private record ChunkResult(String group, String label, ChunkTiming timing) {
    }

    private record GroupResult(
            String group,
            int threads,
            int files,
            int forceCalls,
            long recordsWritten,
            long bytesWritten,
            long totalWallNanos,
            long forceTotalNanos,
            long writeTotalNanos) {
    }

    private record RunResult(GroupResult group, ChunkResult[] chunks) {
    }

    public static void main(String[] args) throws Exception {
        int forceCalls = DEFAULT_FORCE_CALLS;
        int warmupCalls = 1_000;
        Path root = Path.of("data", "filechannel-force-bench");
        for (String arg : args) {
            if (arg.startsWith("--force-calls=")) {
                forceCalls = Integer.parseInt(arg.substring("--force-calls=".length()));
            } else if (arg.startsWith("--warmup=")) {
                warmupCalls = Integer.parseInt(arg.substring("--warmup=".length()));
            } else if (arg.startsWith("--dir=")) {
                root = Path.of(arg.substring("--dir=".length()));
            } else {
                throw new IllegalArgumentException("unknown argument: " + arg);
            }
        }
        if (forceCalls <= 0) {
            throw new IllegalArgumentException("force-calls must be > 0");
        }
        Files.createDirectories(root);
        Path runDir = createRunDirectory(root);

        System.out.printf(Locale.ROOT,
                "BENCH_CONFIG java=%s os=%s batch=%d chunks=%d force_calls_per_chunk=%d "
                        + "warmup_calls_per_chunk=%d record_bytes=%d dir=%s run_dir=%s%n",
                System.getProperty("java.version"), System.getProperty("os.name"),
                BATCH, CHUNKS, forceCalls, warmupCalls, RECORD_BYTES,
                root.toAbsolutePath(), runDir.toAbsolutePath());
        System.out.println("BENCH_MODE serial=4x sequential files serial-a/b/c/d-1024.bin; "
                + "parallel=4 threads on a/b/c/d-1024.bin");
        System.out.println("BENCH_METRIC per_1000_records_ms = total_ms / 1024 / 4");

        AtomicInteger threadNumber = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(CHUNKS, runnable -> {
            int number = threadNumber.incrementAndGet();
            Thread thread = new Thread(runnable, number <= PREFIXES.length
                    ? PREFIXES[number - 1] : "bench-" + number);
            thread.setDaemon(true);
            return thread;
        });
        try {
            if (warmupCalls > 0) {
                Path[] warmupSerialFiles = new Path[CHUNKS];
                Path[] warmupParallelFiles = new Path[CHUNKS];
                for (int i = 0; i < CHUNKS; i++) {
                    warmupSerialFiles[i] = runDir.resolve("warmup-serial-" + PREFIXES[i] + "-1024.bin");
                    warmupParallelFiles[i] = runDir.resolve("warmup-" + PREFIXES[i] + "-1024.bin");
                }
                RunResult warmupSerial = runSerial(
                        warmupSerialFiles, "WARMUP-SERIAL", BATCH, warmupCalls);
                deleteFiles(warmupSerialFiles);
                RunResult warmupParallel = runParallel(
                        executor, warmupParallelFiles, "WARMUP-PARALLEL", BATCH, warmupCalls);
                deleteFiles(warmupParallelFiles);
                System.out.printf(Locale.ROOT,
                        "BENCH_WARMUP force_calls_per_chunk=%d serial_ms=%.1f parallel_ms=%.1f%n",
                        warmupCalls,
                        warmupSerial.group().totalWallNanos() / 1_000_000.0,
                        warmupParallel.group().totalWallNanos() / 1_000_000.0);
            }

            Path[] serialFiles = new Path[CHUNKS];
            Path[] parallelFiles = new Path[CHUNKS];
            for (int i = 0; i < CHUNKS; i++) {
                serialFiles[i] = runDir.resolve("serial-" + PREFIXES[i] + "-1024.bin");
                parallelFiles[i] = runDir.resolve(PREFIXES[i] + "-1024.bin");
            }

            long measuredStart = System.nanoTime();
            RunResult serial = runSerial(serialFiles, "SERIAL", BATCH, forceCalls);
            RunResult parallel = runParallel(
                    executor, parallelFiles, "PARALLEL", BATCH, forceCalls);
            long measuredElapsed = System.nanoTime() - measuredStart;

            printChunkHeader();
            printChunkRows(serial);
            printChunkRows(parallel);
            printGroupHeader();
            printGroupRow(serial.group());
            printGroupRow(parallel.group());
            double serialPer1000 = serial.group().totalWallNanos() / 1_000_000.0 / BATCH / CHUNKS;
            double parallelPer1000 = parallel.group().totalWallNanos() / 1_000_000.0 / BATCH / CHUNKS;
            System.out.printf(Locale.ROOT,
                    "BENCH_COMPARE serial_per1000_records_ms=%.4f parallel_per1000_records_ms=%.4f "
                            + "speedup=%.4f%n",
                    serialPer1000, parallelPer1000, serialPer1000 / parallelPer1000);
            System.out.printf(Locale.ROOT, "BENCH_DONE measured_elapsed_ms=%.1f%n",
                    measuredElapsed / 1_000_000.0);
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5L, TimeUnit.SECONDS);
        }
    }

    private static RunResult runSerial(
            Path[] files, String group, int batch, int forceCalls) throws Exception {
        ChunkResult[] chunks = new ChunkResult[files.length];
        long records = 0L;
        long bytes = 0L;
        long forceTotal = 0L;
        long writeTotal = 0L;
        long totalWall = 0L;
        for (int i = 0; i < files.length; i++) {
            ChunkTiming timing;
            try (FileChannel channel = FileChannel.open(
                    files[i], StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                timing = runChunk(channel, batch, forceCalls);
            }
            chunks[i] = new ChunkResult(group, LABELS[i], timing);
            records += timing.recordsWritten();
            bytes += timing.bytesWritten();
            forceTotal += timing.forceTotalNanos();
            writeTotal += timing.writeTotalNanos();
            totalWall += timing.wallNanos();
        }
        GroupResult result = new GroupResult(
                group, 1, files.length, forceCalls * files.length,
                records, bytes, totalWall, forceTotal, writeTotal);
        return new RunResult(result, chunks);
    }

    private static RunResult runParallel(
            ExecutorService executor,
            Path[] files,
            String group,
            int batch,
            int forceCalls) throws Exception {
        List<FileChannel> channels = new ArrayList<>(files.length);
        try {
            for (Path file : files) {
                channels.add(FileChannel.open(
                        file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE));
            }
            CountDownLatch ready = new CountDownLatch(files.length);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<ChunkTiming>> futures = new ArrayList<>(files.length);
            for (int i = 0; i < files.length; i++) {
                final int index = i;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    if (!start.await(60L, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("benchmark start latch timed out");
                    }
                    return runChunk(channels.get(index), batch, forceCalls);
                }));
            }
            if (!ready.await(60L, TimeUnit.SECONDS)) {
                start.countDown();
                throw new IllegalStateException("benchmark threads did not become ready");
            }
            long groupStart = System.nanoTime();
            start.countDown();
            ChunkTiming[] timings = new ChunkTiming[files.length];
            Throwable failure = null;
            for (int i = 0; i < futures.size(); i++) {
                try {
                    timings[i] = await(futures.get(i));
                } catch (Throwable t) {
                    if (failure == null) {
                        failure = t;
                    }
                }
            }
            long groupWall = System.nanoTime() - groupStart;
            if (failure != null) {
                if (failure instanceof Exception exception) {
                    throw exception;
                }
                throw new RuntimeException(failure);
            }
            ChunkResult[] chunks = new ChunkResult[files.length];
            long records = 0L;
            long bytes = 0L;
            long forceTotal = 0L;
            long writeTotal = 0L;
            for (int i = 0; i < files.length; i++) {
                chunks[i] = new ChunkResult(group, LABELS[i], timings[i]);
                records += timings[i].recordsWritten();
                bytes += timings[i].bytesWritten();
                forceTotal += timings[i].forceTotalNanos();
                writeTotal += timings[i].writeTotalNanos();
                if (channels.get(i).size() != timings[i].bytesWritten()) {
                    throw new IllegalStateException("unexpected file size for " + files[i]);
                }
            }
            GroupResult result = new GroupResult(
                    group, files.length, files.length, forceCalls * files.length,
                    records, bytes, groupWall, forceTotal, writeTotal);
            return new RunResult(result, chunks);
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

    private static ChunkTiming runChunk(FileChannel channel, int batch, int forceCalls) throws Exception {
        ByteBuffer record = ByteBuffer.wrap(newOrderRecordSample());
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
            forceTotalNanos += System.nanoTime() - forceStart;
            recordsWritten += batch;
        }
        long wallNanos = System.nanoTime() - wallStart;
        long expectedBytes = recordsWritten * RECORD_BYTES;
        if (channel.size() != expectedBytes) {
            throw new IllegalStateException("unexpected file size: expected="
                    + expectedBytes + " actual=" + channel.size());
        }
        return new ChunkTiming(
                forceCalls, recordsWritten, expectedBytes,
                forceTotalNanos, writeTotalNanos, wallNanos);
    }

    private static ChunkTiming await(Future<ChunkTiming> future) throws Exception {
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

    private static void printChunkHeader() {
        System.out.println("CHUNK_GROUP,LABEL,FORCE_CALLS,RECORDS_WRITTEN,BYTES_WRITTEN,"
                + "FORCE_TOTAL_MS,AVG_FORCE_MS,WRITE_TOTAL_MS,WALL_MS");
    }

    private static void printChunkRows(RunResult run) {
        for (ChunkResult chunk : run.chunks()) {
            ChunkTiming timing = chunk.timing();
            System.out.printf(Locale.ROOT, "%s,%s,%d,%d,%d,%.1f,%.4f,%.1f,%.1f%n",
                    chunk.group(),
                    chunk.label(),
                    timing.forceCalls(),
                    timing.recordsWritten(),
                    timing.bytesWritten(),
                    timing.forceTotalNanos() / 1_000_000.0,
                    timing.forceTotalNanos() / 1_000_000.0 / timing.forceCalls(),
                    timing.writeTotalNanos() / 1_000_000.0,
                    timing.wallNanos() / 1_000_000.0);
        }
    }

    private static void printGroupHeader() {
        System.out.println("GROUP,THREADS,FILES,FORCE_CALLS,RECORDS_WRITTEN,BYTES_WRITTEN,"
                + "TOTAL_MS,PER_1000_RECORDS_MS,FORCE_TOTAL_MS,AVG_FORCE_MS,WRITE_TOTAL_MS");
    }

    private static void printGroupRow(GroupResult group) {
        double totalMs = group.totalWallNanos() / 1_000_000.0;
        double per1000 = totalMs / BATCH / CHUNKS;
        System.out.printf(Locale.ROOT,
                "%s,%d,%d,%d,%d,%d,%.1f,%.4f,%.1f,%.4f,%.1f%n",
                group.group(),
                group.threads(),
                group.files(),
                group.forceCalls(),
                group.recordsWritten(),
                group.bytesWritten(),
                totalMs,
                per1000,
                group.forceTotalNanos() / 1_000_000.0,
                group.forceTotalNanos() / 1_000_000.0 / group.forceCalls(),
                group.writeTotalNanos() / 1_000_000.0);
    }

    private static void deleteFiles(Path[] files) {
        for (Path file : files) {
            try {
                Files.deleteIfExists(file);
            } catch (Exception ignored) {
                // best effort
            }
        }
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

    private static void writeFully(FileChannel channel, ByteBuffer buffer) throws Exception {
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    private static byte[] newOrderRecordSample() {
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
