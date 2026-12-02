package com.me.seq.receiver;

import com.me.seq.protocol.ModuleId;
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
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 序列号模块的持久化存储：每模块按 opSeq 范围切分 append-only 日志文件，按到达顺序写。
 *
 * <p>文件名 {@code <module>-<首opSeq>-<尾opSeq>.log}，每段覆盖 {@link #OP_SEQ_PER_FILE}
 * 个 opSeq，例如 {@code order-1-1000.log}、{@code order-1001-2000.log}。按 opSeq
 * 的值落段，opSeq 有空洞时段内记录数会少于区间宽度。旧版单文件 {@code <module>.log}
 * 启动时仍会扫描以重建水位，但不再追加。
 *
 * <p>写入与刷盘分离：{@link #appendBatch} 把记录写进操作系统页缓存，写完后立即推进
 * (module, linkType) 链路水位；索引与读取可见性在 {@link #forcePending()} 刷盘成功后
 * 才建立。水位查询不再等待 fsync，刷盘只用于读取可见性与重启恢复。
 *
 * <p>每条记录是「4 字节大端长度 + {@link WalRecordCodec} 字节」。
 *
 * <p>与 {@code seq-server} 的 {@code ModuleWal} 不同：这里不要求模块 opSeq 连续。
 * 模块只为「有出站账单」的输入发 WAL，opSeq 允许有空洞；水位只需要按链路取 max。
 *
 * <p>重启时扫描日志重建水位，遇到 torn tail / 损坏记录就截断到最后一个完整记录。
 */
public final class SeqRecordStore implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(SeqRecordStore.class);

    private static final int LENGTH_PREFIX_BYTES = Integer.BYTES;

    /** 每个日志文件覆盖的 opSeq 范围大小（按 opSeq 值，不是记录条数）。 */
    static final long OP_SEQ_PER_FILE = 1_000L;

    private final Map<ModuleId, ModuleLog> logs = new EnumMap<>(ModuleId.class);
    private final ConcurrentHashMap<LinkKey, AtomicLong> maxLinkSeq = new ConcurrentHashMap<>();

    public SeqRecordStore(Path dir, Set<ModuleId> modules) throws IOException {
        Files.createDirectories(dir);
        for (ModuleId module : modules) {
            logs.put(module, new ModuleLog(dir, module, maxLinkSeq));
        }
    }

    /**
     * 追加一批记录：按模块分组写入页缓存，写完后立即推进链路水位；不刷盘。
     *
     * <p>调用方仍需在满足刷盘间隔后调用 {@link #forcePending()}；刷盘成功前这些记录
     * 不出现在读取 / 查找结果里。
     *
     * @return 写入页缓存的记录数
     */
    public int appendBatch(List<WalRecord> records) throws IOException {
        if (records == null || records.isEmpty()) {
            return 0;
        }
        Map<ModuleLog, List<WalRecord>> byLog = new LinkedHashMap<>();
        for (WalRecord record : records) {
            ModuleLog log = logs.get(ModuleId.fromId(record.module()));
            if (log == null) {
                throw new IOException("record for unopened module: " + record.module());
            }
            byLog.computeIfAbsent(log, ignored -> new ArrayList<>()).add(record);
        }
        for (Map.Entry<ModuleLog, List<WalRecord>> entry : byLog.entrySet()) {
            entry.getKey().append(entry.getValue());
        }
        return records.size();
    }

    /**
     * 把所有已写入页缓存、尚未刷盘的记录刷入磁盘，刷盘成功后才建立索引。
     *
     * @return 本次提交（已 durable）的记录数
     */
    public int forcePending() throws IOException {
        int committed = 0;
        for (ModuleLog log : logs.values()) {
            committed += log.forcePending();
        }
        return committed;
    }

    /** 已写入页缓存的最大链路序号；没有记录时返回 0。 */
    public long maxLinkSeq(ModuleId module, int linkType) {
        AtomicLong value = maxLinkSeq.get(new LinkKey(module, linkType));
        return value == null ? 0 : value.get();
    }

    /** 按写入顺序读取 opSeq >= fromOpSeq 的记录，受 maxBytes / maxRecords 限制。 */
    public ReadResult readRaw(ModuleId module, long fromOpSeq, int maxBytes, int maxRecords) {
        ModuleLog log = logs.get(module);
        return log == null ? new ReadResult(List.of(), false)
                : log.readRaw(fromOpSeq, maxBytes, maxRecords);
    }

    /** 按 (module, linkType, linkSeq) 查找记录字节；没有时返回 null。 */
    public byte[] lookup(ModuleId module, int linkType, long linkSeq) {
        ModuleLog log = logs.get(module);
        return log == null ? null : log.lookup(linkType, linkSeq);
    }

    /** 该模块已持久化的最大 opSeq；没有记录时返回 0。 */
    public long maxOpSeq(ModuleId module) {
        ModuleLog log = logs.get(module);
        return log == null ? 0 : log.maxOpSeq();
    }

    @Override
    public void close() {
        for (ModuleLog log : logs.values()) {
            log.close();
        }
    }

    /** 一次读取的结果；{@code hasMore} 表示后面还有符合 fromOpSeq 的记录。 */
    public record ReadResult(List<byte[]> records, boolean hasMore) {

        public ReadResult {
            records = records == null ? List.of() : List.copyOf(records);
        }
    }

    private record LinkKey(ModuleId module, int linkType) {
    }

    private static final class ModuleLog {

        /** 旧版单文件 {@code <module>.log} 的段标识；只读，不再追加。 */
        private static final long LEGACY_SEGMENT = 0L;

        private final Path dir;
        private final ModuleId module;
        private final String filePrefix;
        private final Path legacyPath;
        private final ConcurrentHashMap<LinkKey, AtomicLong> maxLinkSeq;
        /** 串行化 forcePending，避免两次刷盘重复提交同一批 pending。 */
        private final Object forceLock = new Object();
        private final List<RecordMeta> records = new ArrayList<>();
        private final List<RecordMeta> pending = new ArrayList<>();
        private final Map<LinkRecordKey, RecordMeta> byLink = new HashMap<>();
        /** 非当前段的只读 channel，按需打开；键为段起点。 */
        private final Map<Long, FileChannel> readChannels = new HashMap<>();
        /** 当前追加段的 channel；切段时才切换。 */
        private FileChannel writeChannel;
        private long writeSegmentStart = -1;
        private long writeSegmentSize;
        private long lastOpSeq;

        private ModuleLog(Path dir, ModuleId module,
                          ConcurrentHashMap<LinkKey, AtomicLong> maxLinkSeq) throws IOException {
            this.dir = dir;
            this.module = module;
            this.filePrefix = module.name().toLowerCase(Locale.ROOT) + "-";
            this.legacyPath = dir.resolve(module.name().toLowerCase(Locale.ROOT) + ".log");
            this.maxLinkSeq = maxLinkSeq;
            recover();
        }

        private synchronized void append(List<WalRecord> records) throws IOException {
            if (records.isEmpty()) {
                return;
            }
            // 先全部编码：任一记录非法时在写盘前失败，避免日志出现半批 / torn 写。
            List<byte[]> encodedRecords = new ArrayList<>(records.size());
            for (WalRecord record : records) {
                encodedRecords.add(WalRecordCodec.encode(record));
            }
            List<RecordMeta> added = new ArrayList<>(records.size());
            for (int index = 0; index < encodedRecords.size(); index++) {
                byte[] encoded = encodedRecords.get(index);
                WalRecord record = records.get(index);
                long segmentStart = segmentStart(record.opSeq());
                FileChannel channel = writable(segmentStart);
                long position = writeSegmentSize;
                writeFully(ByteBuffer.allocate(LENGTH_PREFIX_BYTES)
                        .order(ByteOrder.BIG_ENDIAN)
                        .putInt(encoded.length)
                        .flip(), channel, position);
                position += LENGTH_PREFIX_BYTES;
                long payloadOffset = position;
                writeFully(ByteBuffer.wrap(encoded), channel, position);
                position += encoded.length;
                writeSegmentSize = position;
                added.add(new RecordMeta(record.opSeq(), record.linkType(), record.linkSeq(),
                        segmentStart, payloadOffset, encoded.length));
            }
            // 整批写入页缓存成功即推进链路水位，水位查询不再等待 fsync；
            // 索引仍在 forcePending() 刷盘成功后建立。
            for (WalRecord record : records) {
                updateLinkWatermark(record.linkType(), record.linkSeq());
            }
            pending.addAll(added);
        }

        /**
         * 刷盘本模块已写入页缓存的记录；刷盘成功后建立索引。
         *
         * <p>切段时旧段已 force 并关闭，所以这里只需刷当前段，就能覆盖所有待提交
         * 记录。force 持有 append 锁：本类所有调用都在 seq-receiver poll 线程上，
         * 不存在需要并行的写线程。
         */
        private int forcePending() throws IOException {
            synchronized (forceLock) {
                List<RecordMeta> batch;
                synchronized (this) {
                    if (pending.isEmpty()) {
                        return 0;
                    }
                    batch = new ArrayList<>(pending);
                    pending.clear();
                }
                try {
                    synchronized (this) {
                        if (writeChannel != null) {
                            writeChannel.force(false);
                        }
                    }
                } catch (IOException e) {
                    synchronized (this) {
                        pending.addAll(0, batch);
                    }
                    throw e;
                }
                synchronized (this) {
                    for (RecordMeta meta : batch) {
                        index(meta);
                    }
                }
                return batch.size();
            }
        }

        private void recover() throws IOException {
            if (Files.isRegularFile(legacyPath)) {
                recoverFile(legacyPath, LEGACY_SEGMENT, Long.MAX_VALUE);
                log.warn("[{}] legacy WAL file {} is read-only after log split; "
                        + "move it away for a clean start", module, legacyPath.getFileName());
            }
            List<Path> segments = new ArrayList<>();
            try (Stream<Path> stream = Files.list(dir)) {
                for (Path path : stream.toList()) {
                    if (Files.isRegularFile(path) && segmentStartOf(path) >= 0) {
                        segments.add(path);
                    }
                }
            }
            segments.sort(Comparator.comparingLong(this::segmentStartOf));
            for (Path path : segments) {
                long segmentStart = segmentStartOf(path);
                recoverFile(path, segmentStart, segmentStart + OP_SEQ_PER_FILE - 1);
            }
        }

        /** 读取一个日志文件并重建索引；torn tail 截断到最后一条完整记录。 */
        private void recoverFile(Path file, long segmentStart, long lastOpSeqInclusive)
                throws IOException {
            try (FileChannel channel = FileChannel.open(file,
                    StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                long fileSize = channel.size();
                long position = 0;
                while (position + LENGTH_PREFIX_BYTES <= fileSize) {
                    ByteBuffer header = ByteBuffer.allocate(LENGTH_PREFIX_BYTES)
                            .order(ByteOrder.BIG_ENDIAN);
                    if (!readFully(channel, header, position)) {
                        break;
                    }
                    header.flip();
                    int length = header.getInt();
                    if (length <= 0 || position + LENGTH_PREFIX_BYTES + length > fileSize) {
                        break;
                    }
                    long payloadOffset = position + LENGTH_PREFIX_BYTES;
                    byte[] data = new byte[length];
                    if (!readFully(channel, ByteBuffer.wrap(data), payloadOffset)) {
                        break;
                    }
                    WalRecord record;
                    try {
                        record = WalRecordCodec.decode(data);
                    } catch (RuntimeException e) {
                        break;
                    }
                    if (record.module() != module.id()) {
                        break;
                    }
                    if (record.opSeq() < segmentStart || record.opSeq() > lastOpSeqInclusive) {
                        throw new IllegalStateException("WAL record " + record.opSeq()
                                + " outside segment range [" + segmentStart + ", "
                                + lastOpSeqInclusive + "]: " + file);
                    }
                    RecordMeta meta = new RecordMeta(record.opSeq(), record.linkType(),
                            record.linkSeq(), segmentStart, payloadOffset, length);
                    index(meta);
                    updateLinkWatermark(meta.linkType(), meta.linkSeq());
                    position += LENGTH_PREFIX_BYTES + length;
                }
                if (position < fileSize) {
                    channel.truncate(position);
                    channel.force(true);
                }
            }
        }

        private void index(RecordMeta meta) {
            records.add(meta);
            if (meta.linkType() != 0 && meta.linkSeq() > 0) {
                byLink.put(new LinkRecordKey(module, meta.linkType(), meta.linkSeq()), meta);
            }
            lastOpSeq = Math.max(lastOpSeq, meta.opSeq());
        }

        private void updateLinkWatermark(int linkType, long linkSeq) {
            if (linkType == 0) {
                return;
            }
            maxLinkSeq.computeIfAbsent(new LinkKey(module, linkType),
                            ignored -> new AtomicLong())
                    .accumulateAndGet(linkSeq, Math::max);
        }

        private synchronized ReadResult readRaw(long fromOpSeq, int maxBytes, int maxRecords) {
            if (maxBytes <= 0 || maxRecords <= 0) {
                return new ReadResult(List.of(), false);
            }
            List<byte[]> result = new ArrayList<>();
            int bytes = 0;
            int index = 0;
            while (index < records.size() && records.get(index).opSeq() < fromOpSeq) {
                index++;
            }
            while (index < records.size()) {
                RecordMeta meta = records.get(index);
                if (result.size() >= maxRecords) {
                    return new ReadResult(result, true);
                }
                // 单条记录可能大于请求的 maxBytes：只要当前为空就允许它单独返回。
                if (bytes > 0 && bytes + meta.length() > maxBytes) {
                    return new ReadResult(result, true);
                }
                byte[] data;
                try {
                    data = readRecord(meta);
                } catch (IOException e) {
                    return new ReadResult(result, false);
                }
                if (data == null) {
                    return new ReadResult(result, false);
                }
                result.add(data);
                bytes += data.length;
                index++;
            }
            return new ReadResult(result, false);
        }

        private synchronized byte[] lookup(int linkType, long linkSeq) {
            RecordMeta meta = byLink.get(new LinkRecordKey(module, linkType, linkSeq));
            if (meta == null) {
                return null;
            }
            try {
                return readRecord(meta);
            } catch (IOException e) {
                return null;
            }
        }

        private synchronized long maxOpSeq() {
            return lastOpSeq;
        }

        /** 读取一条记录的 payload 字节（不含 4 字节长度前缀）。 */
        private byte[] readRecord(RecordMeta meta) throws IOException {
            ByteBuffer buffer = ByteBuffer.allocate(meta.length());
            if (!readFully(channelFor(meta), buffer, meta.offset())) {
                return null;
            }
            return buffer.array();
        }

        private FileChannel channelFor(RecordMeta meta) throws IOException {
            if (writeChannel != null && meta.segmentStart() == writeSegmentStart) {
                return writeChannel;
            }
            FileChannel cached = readChannels.get(meta.segmentStart());
            if (cached != null) {
                return cached;
            }
            Path path = meta.segmentStart() == LEGACY_SEGMENT
                    ? legacyPath : segmentPath(meta.segmentStart());
            FileChannel channel = FileChannel.open(path, StandardOpenOption.READ);
            readChannels.put(meta.segmentStart(), channel);
            return channel;
        }

        /** 取得 dst 段的写 channel；跨段时先把旧段 force 落盘再切换。 */
        private FileChannel writable(long segmentStart) throws IOException {
            if (writeChannel != null && writeSegmentStart == segmentStart) {
                return writeChannel;
            }
            if (writeChannel != null) {
                // forcePending() 只刷当前段；旧段必须在关闭前 force，否则其记录
                // 会以未落盘状态完成 future。
                writeChannel.force(false);
                writeChannel.close();
                writeChannel = null;
            }
            writeChannel = FileChannel.open(segmentPath(segmentStart),
                    StandardOpenOption.CREATE, StandardOpenOption.READ,
                    StandardOpenOption.WRITE);
            writeSegmentStart = segmentStart;
            writeSegmentSize = writeChannel.size();
            return writeChannel;
        }

        private void writeFully(ByteBuffer buffer, FileChannel channel, long position)
                throws IOException {
            long current = position;
            while (buffer.hasRemaining()) {
                current += channel.write(buffer, current);
            }
        }

        private boolean readFully(FileChannel channel, ByteBuffer buffer, long position)
                throws IOException {
            long current = position;
            while (buffer.hasRemaining()) {
                int read = channel.read(buffer, current);
                if (read < 0) {
                    return false;
                }
                current += read;
            }
            return true;
        }

        private void close() {
            if (writeChannel != null) {
                try {
                    writeChannel.force(true);
                } catch (IOException ignored) {
                    // 关闭阶段尽力刷盘；失败由外部重启/恢复扫描处理。
                }
                try {
                    writeChannel.close();
                } catch (IOException ignored) {
                    // 同上。
                }
                writeChannel = null;
            }
            for (FileChannel channel : readChannels.values()) {
                try {
                    channel.close();
                } catch (IOException ignored) {
                    // 同上。
                }
            }
            readChannels.clear();
        }

        private static long segmentStart(long opSeq) {
            return ((opSeq - 1) / OP_SEQ_PER_FILE) * OP_SEQ_PER_FILE + 1;
        }

        private Path segmentPath(long segmentStart) {
            return dir.resolve(filePrefix + segmentStart + "-"
                    + (segmentStart + OP_SEQ_PER_FILE - 1) + ".log");
        }

        /**
         * 解析本模块分段文件名对应的段起点；不是分段文件时返回 -1。
         * 形如 {@code order-1001-2000.log} 但范围不对的文件会直接报错，
         * 避免静默丢数据。
         */
        private long segmentStartOf(Path path) {
            String name = path.getFileName().toString();
            if (!name.startsWith(filePrefix) || !name.endsWith(".log")) {
                return -1;
            }
            String range = name.substring(filePrefix.length(), name.length() - ".log".length());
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
            if (start != segmentStart(start) || end != start + OP_SEQ_PER_FILE - 1) {
                throw new IllegalStateException("unexpected seq WAL segment name: " + path);
            }
            return start;
        }

        private record LinkRecordKey(ModuleId module, int linkType, long linkSeq) {
        }

        private record RecordMeta(long opSeq, int linkType, long linkSeq,
                                  long segmentStart, long offset, int length) {
        }
    }
}
