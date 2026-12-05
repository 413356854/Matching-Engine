package com.me.seq.server;

import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.SeqProtocol;
import com.me.seq.protocol.Status;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 单模块 WAL：单写线程 + 组提交 + 分段文件。
 *
 * <p>写入线程按 opSeq 连续追加；每批写完 force(false) 后才完成 future。
 * 读取只看 <= durableOpSeq 的记录。重复 append 按 (长度, CRC) 判定。
 *
 * <p>分段文件名形如 {@code account-opseq-1-1000.log}：前缀为模块名，两个数字分别是
 * 段内首条和最后一条 opSeq 的计划范围（满段时为实际范围；进程中途退出时尾段可能未填满，
 * 实际末条以文件内容为准）。
 */
public final class ModuleWal implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ModuleWal.class);
    private static final int MAX_DRAIN = 4096;
    private static final int POLL_MILLIS = 5;

    private final ModuleId module;
    private final Path dir;
    private final String filePrefix;
    private final WalConfig config;

    private final ConcurrentSkipListMap<Long, WalRecordLocation> index = new ConcurrentSkipListMap<>();
    private final ConcurrentHashMap<LinkKey, Long> linkIndex = new ConcurrentHashMap<>();
    private final ConcurrentSkipListMap<Long, SegmentState> segments = new ConcurrentSkipListMap<>();
    private final BlockingQueue<AppendRequest> queue;
    private final Thread writer;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Object segmentLock = new Object();
    private final Object truncateLock = new Object();

    private volatile long lastWrittenOpSeq;
    private volatile long durableOpSeq;
    private volatile boolean faulted;

    private FileChannel channel;
    private Path currentSegmentPath;
    private long currentSegmentFirst;
    private int currentSegmentRecords;

    public ModuleWal(ModuleId module, Path dir, WalConfig config) throws IOException {
        this.module = module;
        this.dir = dir;
        this.filePrefix = module.name().toLowerCase(Locale.ROOT) + "-opseq-";
        this.config = config;
        Files.createDirectories(dir);
        this.queue = new ArrayBlockingQueue<>(config.queueCapacity());
        recover();
        this.writer = new Thread(this::writerLoop,
                "wal-writer-" + module.name().toLowerCase(Locale.ROOT));
        this.writer.setDaemon(true);
        this.writer.start();
    }

    public ModuleId module() {
        return module;
    }

    public CompletableFuture<AppendResult> append(WalRecord record) {
        CompletableFuture<AppendResult> future = new CompletableFuture<>();
        if (record.module() != module.id()) {
            future.complete(new AppendResult(record.opSeq(), durableOpSeq,
                    Status.UNKNOWN_MODULE, 0));
            return future;
        }
        if (!running.get() || faulted) {
            future.complete(new AppendResult(record.opSeq(), durableOpSeq, Status.IO_ERROR, 0));
            return future;
        }
        try {
            queue.put(new AppendRequest(record, future));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.complete(new AppendResult(record.opSeq(), durableOpSeq, Status.IO_ERROR, 0));
        }
        return future;
    }

    public long lastOpSeq() {
        return lastWrittenOpSeq;
    }

    public long durableOpSeq() {
        return durableOpSeq;
    }

    public boolean faulted() {
        return faulted;
    }

    public int pending() {
        return queue.size();
    }

    public List<byte[]> readRaw(long fromOpSeq, int maxBytes, int maxRecords) {
        if (maxBytes <= 0 || maxRecords <= 0) {
            return List.of();
        }
        List<byte[]> result = new ArrayList<>();
        int bytes = 0;
        long end = durableOpSeq;
        for (Map.Entry<Long, WalRecordLocation> entry
                : index.tailMap(fromOpSeq, true).entrySet()) {
            long opSeq = entry.getKey();
            if (opSeq > end) {
                break;
            }
            WalRecordLocation location = entry.getValue();
            if (!result.isEmpty() && bytes + location.length() > maxBytes) {
                break;
            }
            byte[] data;
            try {
                data = readLocation(location);
            } catch (IOException e) {
                throw new IllegalStateException("read WAL failed: " + location, e);
            }
            if (data == null) {
                break;
            }
            result.add(data);
            bytes += data.length;
            if (result.size() >= maxRecords) {
                break;
            }
        }
        return result;
    }

    public WalRecord readRecord(long opSeq) {
        WalRecordLocation location = index.get(opSeq);
        if (location == null || opSeq > durableOpSeq) {
            return null;
        }
        try {
            byte[] data = readLocation(location);
            return data == null ? null : WalRecordCodec.decode(data);
        } catch (IOException e) {
            throw new IllegalStateException("read WAL failed: " + location, e);
        }
    }

    public WalRecord lookup(int linkType, long linkSeq) {
        Long opSeq = linkIndex.get(new LinkKey(module.id(), linkType, linkSeq));
        return opSeq == null ? null : readRecord(opSeq);
    }

    public long maxLinkSeq(int linkType) {
        long max = 0;
        for (LinkKey key : linkIndex.keySet()) {
            if (key.linkType() == linkType) {
                max = Math.max(max, key.linkSeq());
            }
        }
        return max;
    }

    /**
     * 删除整段已满足 floor 的段；当前段永远保留。
     *
     * @return 删除的段数
     */
    public int truncate(long floorOpSeq) {
        synchronized (truncateLock) {
            synchronized (segmentLock) {
                List<Long> victims = new ArrayList<>();
                for (SegmentState state : segments.values()) {
                    if (state.firstOpSeq == currentSegmentFirst) {
                        continue;
                    }
                    if (state.records > 0 && state.lastOpSeq <= floorOpSeq) {
                        victims.add(state.firstOpSeq);
                    }
                }
                int deleted = 0;
                for (long first : victims) {
                    SegmentState state = segments.get(first);
                    if (state == null) {
                        continue;
                    }
                    Path path = state.path;
                    try {
                        Files.deleteIfExists(path);
                    } catch (IOException e) {
                        log.warn("[{}] failed to delete WAL segment {}", module, path, e);
                        continue;
                    }
                    for (long op = state.firstOpSeq; op <= state.lastOpSeq; op++) {
                        index.remove(op);
                    }
                    linkIndex.entrySet().removeIf(entry -> {
                        long op = entry.getValue();
                        return op >= state.firstOpSeq && op <= state.lastOpSeq;
                    });
                    segments.remove(first);
                    deleted++;
                }
                return deleted;
            }
        }
    }

    @Override
    public void close() {
        running.set(false);
        try {
            writer.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (writer.isAlive()) {
            writer.interrupt();
            try {
                writer.join(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        synchronized (segmentLock) {
            closeChannelQuietly();
        }
    }

    // ------------------------------------------------------------------
    // writer
    // ------------------------------------------------------------------

    private void writerLoop() {
        List<AppendRequest> batch = new ArrayList<>(MAX_DRAIN);
        try {
            while (running.get() || !queue.isEmpty()) {
                AppendRequest first;
                try {
                    first = queue.poll(POLL_MILLIS, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                if (first == null) {
                    continue;
                }
                batch.clear();
                batch.add(first);
                queue.drainTo(batch, MAX_DRAIN - 1);
                try {
                    processBatch(batch);
                } catch (Throwable t) {
                    faulted = true;
                    log.error("[{}] WAL writer failed", module, t);
                    failAll(batch);
                }
            }
        } finally {
            failPending();
            synchronized (segmentLock) {
                closeChannelQuietly();
            }
        }
    }

    private void processBatch(List<AppendRequest> batch) throws IOException {
        List<Accepted> accepted = new ArrayList<>(Math.min(batch.size(), 256));
        int pendingBytes = 0;

        for (AppendRequest request : batch) {
            WalRecord record = request.record;
            byte[] encoded;
            try {
                encoded = WalRecordCodec.encode(record);
            } catch (RuntimeException e) {
                request.future.complete(new AppendResult(record.opSeq(), durableOpSeq,
                        Status.IO_ERROR, 0));
                continue;
            }
            int crc = crcOf(encoded);

            if (record.opSeq() <= lastWrittenOpSeq) {
                WalRecordLocation existing = index.get(record.opSeq());
                if (existing == null) {
                    request.future.complete(new AppendResult(record.opSeq(), durableOpSeq,
                            Status.OUT_OF_ORDER, 0));
                } else if (existing.length() == encoded.length && existing.crc() == crc) {
                    request.future.complete(new AppendResult(record.opSeq(), durableOpSeq,
                            Status.DUPLICATE, crc));
                } else {
                    request.future.complete(new AppendResult(record.opSeq(), durableOpSeq,
                            Status.CONTENT_MISMATCH, crc));
                }
                continue;
            }
            if (record.opSeq() != lastWrittenOpSeq + 1) {
                request.future.complete(new AppendResult(record.opSeq(), durableOpSeq,
                        Status.OUT_OF_ORDER, 0));
                continue;
            }

            WalRecordLocation location = write(encoded, record.opSeq());
            index.put(record.opSeq(), location);
            if (record.linkType() != 0) {
                linkIndex.put(new LinkKey(module.id(), record.linkType(), record.linkSeq()),
                        record.opSeq());
            }
            lastWrittenOpSeq = record.opSeq();
            accepted.add(new Accepted(request, crc));
            pendingBytes += encoded.length;

            boolean flushByBytes = config.flushBytes() > 0
                    && pendingBytes >= config.flushBytes();
            if (flushByBytes) {
                flushAccepted(accepted);
                pendingBytes = 0;
            }
        }
        flushAccepted(accepted);
    }

    private void flushAccepted(List<Accepted> accepted) throws IOException {
        if (accepted.isEmpty()) {
            return;
        }
        try {
            synchronized (segmentLock) {
                if (config.fsync()) {
                    channel.force(false);
                }
            }
        } catch (IOException e) {
            faulted = true;
            for (Accepted item : accepted) {
                item.request.future.complete(new AppendResult(
                        item.request.record.opSeq(), durableOpSeq, Status.IO_ERROR, item.crc));
            }
            throw e;
        }
        durableOpSeq = lastWrittenOpSeq;
        for (Accepted item : accepted) {
            item.request.future.complete(new AppendResult(
                    item.request.record.opSeq(), durableOpSeq, Status.OK, item.crc));
        }
        accepted.clear();
    }

    private WalRecordLocation write(byte[] encoded, long opSeq) throws IOException {
        synchronized (segmentLock) {
            if (channel == null || currentSegmentRecords >= config.segmentRecords()) {
                rollSegment();
            }
            long offset = channel.position();
            ByteBuffer buffer = ByteBuffer.wrap(encoded);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            SegmentState state = segments.get(currentSegmentFirst);
            if (state == null) {
                state = new SegmentState(currentSegmentFirst, currentSegmentPath);
                segments.put(currentSegmentFirst, state);
            }
            state.lastOpSeq = opSeq;
            state.records++;
            currentSegmentRecords++;
            return new WalRecordLocation(currentSegmentPath, offset, encoded.length, crcOf(encoded));
        }
    }

    private void rollSegment() throws IOException {
        if (channel != null) {
            channel.force(false);
            channel.close();
            channel = null;
        }
        currentSegmentFirst = lastWrittenOpSeq + 1;
        currentSegmentPath = segmentPath(currentSegmentFirst);
        channel = FileChannel.open(currentSegmentPath,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.READ);
        currentSegmentRecords = 0;
        segments.putIfAbsent(currentSegmentFirst,
                new SegmentState(currentSegmentFirst, currentSegmentPath));
    }

    private void failAll(List<AppendRequest> batch) {
        for (AppendRequest request : batch) {
            if (!request.future.isDone()) {
                request.future.complete(new AppendResult(request.record.opSeq(), durableOpSeq,
                        Status.IO_ERROR, 0));
            }
        }
    }

    private void failPending() {
        AppendRequest request;
        while ((request = queue.poll()) != null) {
            if (!request.future.isDone()) {
                request.future.complete(new AppendResult(request.record.opSeq(), durableOpSeq,
                        Status.IO_ERROR, 0));
            }
        }
    }

    private void closeChannelQuietly() {
        if (channel != null) {
            try {
                if (config.fsync() && channel.isOpen()) {
                    channel.force(false);
                }
                channel.close();
            } catch (java.nio.channels.ClosedByInterruptException e) {
                // writer 被中断时通道已关闭；force 会抛这个异常，忽略。
            } catch (IOException e) {
                log.warn("[{}] failed to close WAL channel", module, e);
            }
            channel = null;
        }
    }

    // ------------------------------------------------------------------
    // recovery
    // ------------------------------------------------------------------

    private void recover() throws IOException {
        List<Path> files = new ArrayList<>();
        try (Stream<Path> stream = Files.list(dir)) {
            for (Path path : stream.toList()) {
                if (Files.isRegularFile(path) && segmentStartOf(path) >= 0) {
                    files.add(path);
                }
            }
        }
        files.sort(Comparator.comparingLong(this::segmentStartOf));

        long last = 0;
        boolean any = false;
        Path lastFile = null;
        int lastCount = 0;

        for (int i = 0; i < files.size(); i++) {
            Path file = files.get(i);
            long firstOpSeq = segmentStartOf(file);
            long fileLast = firstOpSeq - 1;
            int count = 0;
            long validEnd;
            boolean torn = false;

            try (FileChannel ch = FileChannel.open(file,
                    StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                long size = ch.size();
                long position = 0;
                while (size - position >= SeqProtocol.WAL_HEADER_LEN) {
                    byte[] header = readFully(ch, position, SeqProtocol.WAL_HEADER_LEN);
                    if (header == null) {
                        torn = true;
                        break;
                    }
                    int total;
                    try {
                        total = WalRecordCodec.totalLength(header);
                    } catch (RuntimeException e) {
                        torn = true;
                        break;
                    }
                    if (size - position < total) {
                        torn = true;
                        break;
                    }
                    byte[] bytes = readFully(ch, position, total);
                    if (bytes == null) {
                        torn = true;
                        break;
                    }
                    WalRecord record;
                    try {
                        record = WalRecordCodec.decode(bytes);
                    } catch (RuntimeException e) {
                        torn = true;
                        break;
                    }
                    if (record.module() != module.id()) {
                        throw new IllegalStateException("WAL module mismatch in " + file
                                + ": expected " + module.id() + ", got " + record.module());
                    }
                    if (!any) {
                        last = record.opSeq() - 1;
                        any = true;
                    }
                    if (count == 0 && record.opSeq() != firstOpSeq) {
                        throw new IllegalStateException("WAL segment first opSeq mismatch: file="
                                + file + ", record=" + record.opSeq());
                    }
                    if (record.opSeq() != last + 1) {
                        throw new IllegalStateException("WAL gap: expected " + (last + 1)
                                + ", got " + record.opSeq() + " in " + file);
                    }
                    index.put(record.opSeq(),
                            new WalRecordLocation(file, position, total, crcOf(bytes)));
                    if (record.linkType() != 0) {
                        linkIndex.put(new LinkKey(module.id(), record.linkType(), record.linkSeq()),
                                record.opSeq());
                    }
                    last = record.opSeq();
                    fileLast = record.opSeq();
                    count++;
                    position += total;
                }
                validEnd = position;
                if (validEnd < size) {
                    ch.truncate(validEnd);
                    ch.force(true);
                    if (i < files.size() - 1) {
                        throw new IllegalStateException(
                                "torn WAL record before later segments: " + file);
                    }
                }
            }

            if (count == 0) {
                Files.deleteIfExists(file);
                continue;
            }
            SegmentState state = new SegmentState(firstOpSeq, file);
            state.lastOpSeq = fileLast;
            state.records = count;
            segments.put(firstOpSeq, state);
            lastFile = file;
            lastCount = count;
        }

        lastWrittenOpSeq = last;
        durableOpSeq = last;
        if (lastFile != null) {
            currentSegmentPath = lastFile;
            currentSegmentFirst = segmentStartOf(lastFile);
            currentSegmentRecords = lastCount;
            channel = FileChannel.open(lastFile,
                    StandardOpenOption.READ, StandardOpenOption.WRITE);
            channel.position(channel.size());
        }
    }

    /**
     * 解析分段文件名对应的段起点；不是本模块分段文件时返回 -1。
     * 形如 {@code account-opseq-1-1000.log}；末位数字是段创建时的计划范围，
     * 配置的 segmentRecords 变化时可能与实际条数不同，以文件内容为准。
     */
    private long segmentStartOf(Path path) {
        String name = path.getFileName().toString();
        String suffix = ".log";
        if (!name.startsWith(filePrefix) || !name.endsWith(suffix)) {
            return -1;
        }
        String range = name.substring(filePrefix.length(), name.length() - suffix.length());
        int dash = range.indexOf('-');
        if (dash <= 0 || dash == range.length() - 1) {
            return -1;
        }
        long start;
        long end;
        try {
            start = Long.parseLong(range.substring(0, dash));
            end = Long.parseLong(range.substring(dash + 1));
        } catch (NumberFormatException e) {
            return -1;
        }
        return start > 0 && end >= start ? start : -1;
    }

    private Path segmentPath(long firstOpSeq) {
        long lastOpSeq = firstOpSeq + config.segmentRecords() - 1;
        return dir.resolve(filePrefix + firstOpSeq + "-" + lastOpSeq + ".log");
    }

    private static int crcOf(byte[] encoded) {
        return ByteBuffer.wrap(encoded).order(ByteOrder.LITTLE_ENDIAN).getInt(36);
    }

    private byte[] readLocation(WalRecordLocation location) throws IOException {
        try (FileChannel ch = FileChannel.open(location.segment(), StandardOpenOption.READ)) {
            return readFully(ch, location.offset(), location.length());
        }
    }

    private static byte[] readFully(FileChannel channel, long position, int length)
            throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(length);
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, position + buffer.position());
            if (read < 0) {
                return null;
            }
        }
        return buffer.array();
    }

    private record AppendRequest(WalRecord record, CompletableFuture<AppendResult> future) {
    }

    private record Accepted(AppendRequest request, int crc) {
    }

    private static final class SegmentState {
        private final long firstOpSeq;
        private final Path path;
        private long lastOpSeq;
        private int records;

        private SegmentState(long firstOpSeq, Path path) {
            this.firstOpSeq = firstOpSeq;
            this.path = path;
            this.lastOpSeq = firstOpSeq - 1;
        }
    }
}
