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

/**
 * 1024 记录/force 的文件扩缩容对比基准。
 *
 * <p>每个文件执行 1000 次 force，每次 force 前执行 1024 次 write（每条 61 B）。
 * 每组使用 files 个文件，比较：</p>
 * <ul>
 *   <li>组 A：files/2 个线程，每线程依次执行 2 个文件；</li>
 *   <li>组 B：files 个线程，每线程执行 1 个文件。</li>
 * </ul>
 *
 * <p>每组总记录数 = files × 1000 × 1024；每 1000 条记录耗时 = 组总耗时 ÷ 1024 ÷ files。</p>
 *
 * <p>默认 files=16，即 8 线程 ×2 文件（8T2F）对比 16 线程 ×1 文件（16T1F）。
 * 该文件不是 JUnit 用例，不会在 mvn test 中自动执行。</p>
 */
public final class FileChannelForce1024ThreadScalingBenchmark {

    private static final int BATCH = 1024;
    private static final int RECORD_BYTES = 61;
    private static final int DEFAULT_FILES = 16;
    private static final int DEFAULT_FORCE_CALLS = 1_000;
    private static final int DEFAULT_WARMUP_CALLS = 200;

    private record FileTiming(
            int forceCalls,
            long recordsWritten,
            long bytesWritten,
            long forceTotalNanos,
            long writeTotalNanos,
            long wallNanos) {
    }

    private record WorkerResult(
            String group,
            String worker,
            String files,
            int forceCalls,
            long recordsWritten,
            long bytesWritten,
            long wallNanos,
            long forceTotalNanos,
            long writeTotalNanos) {
    }

    private record GroupResult(
            String group,
            int workers,
            int files,
            int forceCalls,
            long recordsWritten,
            long bytesWritten,
            long wallNanos,
            long forceTotalNanos,
            long writeTotalNanos) {
    }

    private record RunResult(GroupResult group, WorkerResult[] workers) {
    }

    public static void main(String[] args) throws Exception {
        int fileCount = DEFAULT_FILES;
        int forceCalls = DEFAULT_FORCE_CALLS;
        int warmupCalls = DEFAULT_WARMUP_CALLS;
        Path root = Path.of("data", "filechannel-force-bench");
        for (String arg : args) {
            if (arg.startsWith("--files=")) {
                fileCount = Integer.parseInt(arg.substring("--files=".length()));
            } else if (arg.startsWith("--force-calls=")) {
                forceCalls = Integer.parseInt(arg.substring("--force-calls=".length()));
            } else if (arg.startsWith("--warmup=")) {
                warmupCalls = Integer.parseInt(arg.substring("--warmup=".length()));
            } else if (arg.startsWith("--dir=")) {
                root = Path.of(arg.substring("--dir=".length()));
            } else {
                throw new IllegalArgumentException("unknown argument: " + arg);
            }
        }
        if (fileCount <= 0 || (fileCount & 1) != 0) {
            throw new IllegalArgumentException("files must be a positive even number");
        }
        if (fileCount > 26) {
            throw new IllegalArgumentException("files must be <= 26 for a..z file names");
        }
        if (forceCalls <= 0) {
            throw new IllegalArgumentException("force-calls must be > 0");
        }
        String[] prefixes = new String[fileCount];
        for (int i = 0; i < fileCount; i++) {
            prefixes[i] = String.valueOf((char) ('a' + i));
        }
        int workersA = fileCount / 2;
        int workersB = fileCount;
        String groupA = workersA + "T2F";
        String groupB = workersB + "T1F";

        Files.createDirectories(root);
        Path runDir = createRunDirectory(root);
        System.out.printf(Locale.ROOT,
                "BENCH_CONFIG java=%s os=%s batch=%d files_per_group=%d group_a=%s group_b=%s "
                        + "force_calls_per_file=%d warmup_calls_per_file=%d record_bytes=%d "
                        + "dir=%s run_dir=%s%n",
                System.getProperty("java.version"), System.getProperty("os.name"),
                BATCH, fileCount, groupA, groupB, forceCalls, warmupCalls, RECORD_BYTES,
                root.toAbsolutePath(), runDir.toAbsolutePath());
        System.out.printf(Locale.ROOT,
                "BENCH_MODE %s=%d threads x 2 files; %s=%d threads x 1 file; files a..%s%n",
                groupA, workersA, groupB, workersB, prefixes[fileCount - 1]);
        System.out.printf(Locale.ROOT,
                "BENCH_METRIC per_1000_records_ms = total_ms / 1024 / %d%n", fileCount);

        ExecutorService executor = Executors.newFixedThreadPool(fileCount, runnable -> {
            Thread thread = new Thread(runnable, "worker-" + System.nanoTime());
            thread.setDaemon(true);
            return thread;
        });
        try {
            if (warmupCalls > 0) {
                Path warmupADir = runDir.resolve("warmup-" + groupA.toLowerCase(Locale.ROOT));
                Path warmupBDir = runDir.resolve("warmup-" + groupB.toLowerCase(Locale.ROOT));
                Path[] warmupAFiles = createFiles(warmupADir, prefixes);
                RunResult warmupA = runGroup(
                        executor, warmupAFiles, "WARMUP-" + groupA,
                        workersA, 2, BATCH, warmupCalls);
                deleteFiles(warmupAFiles);
                Files.deleteIfExists(warmupADir);

                Path[] warmupBFiles = createFiles(warmupBDir, prefixes);
                RunResult warmupB = runGroup(
                        executor, warmupBFiles, "WARMUP-" + groupB,
                        workersB, 1, BATCH, warmupCalls);
                deleteFiles(warmupBFiles);
                Files.deleteIfExists(warmupBDir);
                System.out.printf(Locale.ROOT,
                        "BENCH_WARMUP force_calls_per_file=%d %s_ms=%.1f %s_ms=%.1f%n",
                        warmupCalls,
                        groupA, warmupA.group().wallNanos() / 1_000_000.0,
                        groupB, warmupB.group().wallNanos() / 1_000_000.0);
            }

            Path dirA = runDir.resolve(groupA.toLowerCase(Locale.ROOT));
            Path dirB = runDir.resolve(groupB.toLowerCase(Locale.ROOT));
            Path[] filesA = createFiles(dirA, prefixes);
            Path[] filesB = createFiles(dirB, prefixes);

            long measuredStart = System.nanoTime();
            RunResult resultA = runGroup(
                    executor, filesA, groupA, workersA, 2, BATCH, forceCalls);
            RunResult resultB = runGroup(
                    executor, filesB, groupB, workersB, 1, BATCH, forceCalls);
            long measuredElapsed = System.nanoTime() - measuredStart;

            printWorkerHeader();
            printWorkers(resultA);
            printWorkers(resultB);
            printGroupHeader();
            printGroup(resultA.group());
            printGroup(resultB.group());
            double per1000A = resultA.group().wallNanos()
                    / 1_000_000.0 / BATCH / fileCount;
            double per1000B = resultB.group().wallNanos()
                    / 1_000_000.0 / BATCH / fileCount;
            System.out.printf(Locale.ROOT,
                    "BENCH_COMPARE %s_per1000_records_ms=%.4f %s_per1000_records_ms=%.4f "
                            + "ratio_a_over_b=%.4f%n",
                    groupA, per1000A, groupB, per1000B, per1000A / per1000B);
            System.out.printf(Locale.ROOT, "BENCH_DONE measured_elapsed_ms=%.1f%n",
                    measuredElapsed / 1_000_000.0);
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5L, TimeUnit.SECONDS);
        }
    }

    private static RunResult runGroup(
            ExecutorService executor,
            Path[] files,
            String group,
            int workers,
            int filesPerWorker,
            int batch,
            int forceCalls) throws Exception {
        if (files.length != workers * filesPerWorker) {
            throw new IllegalArgumentException("files/workers mismatch");
        }
        CountDownLatch ready = new CountDownLatch(workers);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<WorkerResult>> futures = new ArrayList<>(workers);
        for (int worker = 0; worker < workers; worker++) {
            final int workerIndex = worker;
            futures.add(executor.submit(() -> {
                ready.countDown();
                if (!start.await(60L, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("benchmark start latch timed out");
                }
                long wallStart = System.nanoTime();
                long records = 0L;
                long bytes = 0L;
                long forceTotal = 0L;
                long writeTotal = 0L;
                StringBuilder names = new StringBuilder();
                for (int j = 0; j < filesPerWorker; j++) {
                    int fileIndex = workerIndex * filesPerWorker + j;
                    if (names.length() > 0) {
                        names.append(',');
                    }
                    names.append(fileNameOf(files[fileIndex]));
                    FileTiming timing;
                    try (FileChannel channel = FileChannel.open(
                            files[fileIndex],
                            StandardOpenOption.CREATE_NEW,
                            StandardOpenOption.WRITE)) {
                        timing = runFile(channel, batch, forceCalls);
                    }
                    records += timing.recordsWritten();
                    bytes += timing.bytesWritten();
                    forceTotal += timing.forceTotalNanos();
                    writeTotal += timing.writeTotalNanos();
                }
                long wallNanos = System.nanoTime() - wallStart;
                return new WorkerResult(
                        group,
                        "W" + (workerIndex + 1),
                        names.toString(),
                        forceCalls * filesPerWorker,
                        records,
                        bytes,
                        wallNanos,
                        forceTotal,
                        writeTotal);
            }));
        }
        if (!ready.await(60L, TimeUnit.SECONDS)) {
            start.countDown();
            throw new IllegalStateException("benchmark workers did not become ready");
        }
        long groupStart = System.nanoTime();
        start.countDown();
        WorkerResult[] results = new WorkerResult[workers];
        Throwable failure = null;
        for (int i = 0; i < futures.size(); i++) {
            try {
                results[i] = await(futures.get(i));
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
        long records = 0L;
        long bytes = 0L;
        long forceTotal = 0L;
        long writeTotal = 0L;
        for (WorkerResult result : results) {
            records += result.recordsWritten();
            bytes += result.bytesWritten();
            forceTotal += result.forceTotalNanos();
            writeTotal += result.writeTotalNanos();
        }
        GroupResult groupResult = new GroupResult(
                group,
                workers,
                files.length,
                forceCalls * files.length,
                records,
                bytes,
                groupWall,
                forceTotal,
                writeTotal);
        return new RunResult(groupResult, results);
    }

    private static FileTiming runFile(FileChannel channel, int batch, int forceCalls)
            throws Exception {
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
        return new FileTiming(
                forceCalls, recordsWritten, expectedBytes,
                forceTotalNanos, writeTotalNanos, wallNanos);
    }

    private static WorkerResult await(Future<WorkerResult> future) throws Exception {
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

    private static String fileNameOf(Path file) {
        String name = file.getFileName().toString();
        int dash = name.indexOf('-');
        return dash > 0 ? name.substring(0, dash) : name;
    }

    private static Path[] createFiles(Path directory, String[] prefixes) throws Exception {
        Files.createDirectories(directory);
        Path[] files = new Path[prefixes.length];
        for (int i = 0; i < prefixes.length; i++) {
            files[i] = directory.resolve(prefixes[i] + "-1024.bin");
        }
        return files;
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

    private static void printWorkerHeader() {
        System.out.println("GROUP,WORKER,FILES,FORCE_CALLS,RECORDS_WRITTEN,BYTES_WRITTEN,"
                + "WALL_MS,FORCE_TOTAL_MS,AVG_FORCE_MS,WRITE_TOTAL_MS");
    }

    private static void printWorkers(RunResult run) {
        for (WorkerResult worker : run.workers()) {
            System.out.printf(Locale.ROOT, "%s,%s,%s,%d,%d,%d,%.1f,%.1f,%.4f,%.1f%n",
                    worker.group(),
                    worker.worker(),
                    worker.files(),
                    worker.forceCalls(),
                    worker.recordsWritten(),
                    worker.bytesWritten(),
                    worker.wallNanos() / 1_000_000.0,
                    worker.forceTotalNanos() / 1_000_000.0,
                    worker.forceTotalNanos() / 1_000_000.0 / worker.forceCalls(),
                    worker.writeTotalNanos() / 1_000_000.0);
        }
    }

    private static void printGroupHeader() {
        System.out.println("GROUP,WORKERS,FILES,FORCE_CALLS,RECORDS_WRITTEN,BYTES_WRITTEN,"
                + "TOTAL_MS,PER_1000_RECORDS_MS,FORCE_TOTAL_MS,AVG_FORCE_MS,WRITE_TOTAL_MS");
    }

    private static void printGroup(GroupResult group) {
        double totalMs = group.wallNanos() / 1_000_000.0;
        double per1000 = totalMs / BATCH / group.files();
        System.out.printf(Locale.ROOT,
                "%s,%d,%d,%d,%d,%d,%.1f,%.4f,%.1f,%.4f,%.1f%n",
                group.group(),
                group.workers(),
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
