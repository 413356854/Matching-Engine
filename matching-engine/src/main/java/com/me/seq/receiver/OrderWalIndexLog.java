package com.me.seq.receiver;

import com.me.seq.protocol.OrderIndexPage;
import com.me.seq.protocol.OrderWalIndexEntry;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.LongConsumer;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ORDER 模块 WAL 索引：{@code order/order-opseq-<start>-<end>.log}。
 *
 * <p>一次输入一行 {@link OrderWalIndexEntry}，按 opSeq 每 1000 号分段。索引只保留
 * 输入的定位信息（Kafka topic/partition/offset 或对端 linkType/linkSeq），参数块
 * 仍在链路文件里：
 * <ul>
 *   <li>Kafka：回放时按 topic/partition/offset 到 Kafka 取原记录；</li>
 *   <li>{@code FREEZE_ACK}：回放时按 linkSeq 到账户链路文件取回执参数。</li>
 * </ul>
 *
 * <p>同一 opSeq 允许多行（journal + 完成记录）；读取按 opSeq 稳定排序，同 opSeq
 * 保持写入顺序，分页不拆组。
 *
 * <p>线程模型：append 在 seq-receiver-poll 线程；force 在 seq-wal-flusher 线程；
 * read 在 2005 查询线程。三者共用本对象的锁，索引写入量远小于链路文件。
 */
final class OrderWalIndexLog {

    private static final Logger log = LoggerFactory.getLogger(OrderWalIndexLog.class);

    static final long OP_SEQ_PER_FILE = 1_000L;

    private static final String FILE_PREFIX = "order-opseq-";

    private final Path dir;
    private final LongConsumer maxOpSeqUpdater;
    /** 已存在的段起点，升序；读写都在锁内。 */
    private final TreeSet<Long> segments = new TreeSet<>();
    /** 段起点 → 写 channel；按需打开。 */
    private final Map<Long, FileChannel> channels = new HashMap<>();
    private final Set<FileChannel> dirty = new java.util.HashSet<>();
    private long pendingMaxOpSeq;
    private boolean closed;

    OrderWalIndexLog(Path dir, LongConsumer maxOpSeqUpdater) {
        this.dir = dir;
        this.maxOpSeqUpdater = maxOpSeqUpdater;
    }

    /** 启动扫描：校验文件、截断 torn tail、恢复段集合与 maxOpSeq。 */
    synchronized void recover() throws IOException {
        Files.createDirectories(dir);
        List<Path> files = new ArrayList<>();
        try (Stream<Path> stream = Files.list(dir)) {
            for (Path path : stream.toList()) {
                if (Files.isRegularFile(path) && segmentStartOf(path) >= 0) {
                    files.add(path);
                }
            }
        }
        files.sort(Comparator.comparingLong(OrderWalIndexLog::segmentStartOf));
        long max = 0;
        for (Path file : files) {
            long start = segmentStartOf(file);
            segments.add(start);
            max = Math.max(max, recoverFile(file, start));
        }
        if (max > 0) {
            maxOpSeqUpdater.accept(max);
        }
    }

    /** 追加一批索引项（保持传入顺序）；不刷盘。 */
    synchronized void appendAll(List<OrderWalIndexEntry> entries) throws IOException {
        if (entries == null || entries.isEmpty()) {
            return;
        }
        for (OrderWalIndexEntry entry : entries) {
            long start = segmentStart(entry.opSeq());
            FileChannel channel = channel(start);
            byte[] bytes = entry.encode();
            long position = channel.size();
            writeFully(channel, ByteBuffer.wrap(bytes), position);
            dirty.add(channel);
            pendingMaxOpSeq = Math.max(pendingMaxOpSeq, entry.opSeq());
        }
    }

    /** 刷盘成功后推进 maxOpSeq（快照 / 恢复以它判断 WAL 是否追平）。 */
    synchronized void forcePending() throws IOException {
        if (dirty.isEmpty()) {
            return;
        }
        for (FileChannel channel : dirty) {
            channel.force(false);
        }
        if (pendingMaxOpSeq > 0) {
            maxOpSeqUpdater.accept(pendingMaxOpSeq);
        }
        dirty.clear();
        pendingMaxOpSeq = 0;
    }

    /**
     * 从 {@code fromOpSeq} 读一页索引；同一 opSeq 的多行整组返回。
     *
     * <p>只读取填满本页所需的段：从 {@code fromOpSeq} 所在段开始逐段读，页满后遇到
     * 下一组即返回；页恰好在段尾填满时只多预读一段判断 {@code hasMore}，不再扫描
     * 索引尾部。回放逐页推进时总 IO 与页数成正比，而不是 O(N²)。
     *
     * <p>段内按 opSeq 稳定排序：并发 ack handler 的 opSeq 到达顺序可能乱序；
     * 同 opSeq 的多行保持文件写入顺序（journal 在完成记录之前）。
     */
    synchronized OrderIndexPage read(long fromOpSeq, int maxBytes, int maxRecords) {
        int byteLimit = maxBytes <= 0 ? Integer.MAX_VALUE : maxBytes;
        int recordLimit = maxRecords <= 0 ? Integer.MAX_VALUE : maxRecords;
        List<OrderWalIndexEntry> page = new ArrayList<>();
        int bytes = 0;
        long first = segmentStart(fromOpSeq);
        // segments 只在 recover / append 时变化；本方法持有同一把锁，迭代期间不会并发修改。
        for (Long start : segments.tailSet(first, true)) {
            Path path = segmentPath(start);
            if (!Files.isRegularFile(path)) {
                continue;
            }
            List<OrderWalIndexEntry> entries = readSegment(path, start);
            if (start == first) {
                entries.removeIf(entry -> entry.opSeq() < fromOpSeq);
            }
            entries.sort(Comparator.comparingLong(OrderWalIndexEntry::opSeq));
            int index = 0;
            while (index < entries.size()) {
                int end = index + 1;
                while (end < entries.size()
                        && entries.get(end).opSeq() == entries.get(index).opSeq()) {
                    end++;
                }
                int groupBytes = (end - index) * OrderWalIndexEntry.ENTRY_BYTES;
                if (!page.isEmpty()
                        && (page.size() >= recordLimit || bytes + groupBytes > byteLimit)) {
                    // 页已满且后面还有条目：当前段后续组或后续段都算 hasMore。
                    return new OrderIndexPage(page, true, page.get(page.size() - 1).opSeq());
                }
                for (; index < end; index++) {
                    page.add(entries.get(index));
                }
                bytes += groupBytes;
            }
        }
        long lastOpSeq = page.isEmpty() ? fromOpSeq - 1 : page.get(page.size() - 1).opSeq();
        return new OrderIndexPage(page, false, lastOpSeq);
    }

    synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        for (FileChannel channel : channels.values()) {
            try {
                channel.force(true);
            } catch (IOException ignored) {
                // 关闭阶段尽力刷盘；失败由启动扫描处理。
            }
            try {
                channel.close();
            } catch (IOException ignored) {
                // 同上。
            }
        }
        channels.clear();
        dirty.clear();
    }

    // ------------------------------------------------------------------
    // 内部
    // ------------------------------------------------------------------

    /**
     * 读取一个段文件的全部索引项。
     *
     * <p>整段一次读入后在内存中按 48B 切分：段文件按 opSeq 区间分段（每段 ≤1000 个
     * opSeq，最多两行/opSeq），正常只有几十 KB；逐条 48B pread 会让一次段读取的
     * 耗时几乎全部耗在 syscall 上（实测 1000 次位置读 ≈5.3ms，整段一次读 ≈9µs）。
     */
    private List<OrderWalIndexEntry> readSegment(Path path, long segmentStart) {
        List<OrderWalIndexEntry> entries = new ArrayList<>();
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            int size = (int) Math.min(channel.size(), Integer.MAX_VALUE);
            ByteBuffer buffer = ByteBuffer.allocate(size);
            readFully(channel, buffer, 0);
            byte[] bytes = buffer.array();
            int entriesInFile = buffer.position() / OrderWalIndexEntry.ENTRY_BYTES;
            for (int index = 0; index < entriesInFile; index++) {
                int offset = index * OrderWalIndexEntry.ENTRY_BYTES;
                OrderWalIndexEntry entry;
                try {
                    entry = OrderWalIndexEntry.decode(bytes, offset);
                } catch (RuntimeException e) {
                    log.error("order index entry corrupt; stop reading segment: file={}, "
                            + "position={}", path, offset);
                    break;
                }
                if (entry.opSeq() < segmentStart
                        || entry.opSeq() > segmentStart + OP_SEQ_PER_FILE - 1) {
                    log.error("order index opSeq outside segment range: file={}, opSeq={}",
                            path, entry.opSeq());
                    break;
                }
                entries.add(entry);
            }
        } catch (IOException e) {
            log.error("failed to read order index segment: {}", path, e);
        }
        return entries;
    }

    /**
     * 恢复一个段：整段一次读入后逐条校验并截断 torn tail；返回本段最大 opSeq。
     *
     * <p>与 {@link #readSegment} 相同，为避免逐条 48B pread 的 syscall 开销，整段
     * 一次读入；截断点取最后一个完整且校验通过的条目末尾。
     */
    private long recoverFile(Path file, long segmentStart) throws IOException {
        long max = 0;
        try (FileChannel channel = FileChannel.open(file,
                StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            long size = channel.size();
            int readSize = (int) Math.min(size, Integer.MAX_VALUE);
            ByteBuffer buffer = ByteBuffer.allocate(readSize);
            readFully(channel, buffer, 0);
            byte[] bytes = buffer.array();
            int entriesInFile = buffer.position() / OrderWalIndexEntry.ENTRY_BYTES;
            int validBytes = 0;
            for (int index = 0; index < entriesInFile; index++) {
                int offset = index * OrderWalIndexEntry.ENTRY_BYTES;
                OrderWalIndexEntry entry;
                try {
                    entry = OrderWalIndexEntry.decode(bytes, offset);
                } catch (RuntimeException e) {
                    log.error("truncating corrupt order index tail: file={}, position={}",
                            file, offset);
                    break;
                }
                if (entry.opSeq() < segmentStart
                        || entry.opSeq() > segmentStart + OP_SEQ_PER_FILE - 1) {
                    log.error("truncating order index with opSeq outside segment: file={}, "
                            + "opSeq={}", file, entry.opSeq());
                    break;
                }
                max = Math.max(max, entry.opSeq());
                validBytes = offset + OrderWalIndexEntry.ENTRY_BYTES;
            }
            if (validBytes < size) {
                channel.truncate(validBytes);
                channel.force(true);
            }
        }
        return max;
    }

    private FileChannel channel(long segmentStart) throws IOException {
        FileChannel channel = channels.get(segmentStart);
        if (channel != null) {
            return channel;
        }
        Path path = segmentPath(segmentStart);
        channel = FileChannel.open(path, StandardOpenOption.CREATE,
                StandardOpenOption.READ, StandardOpenOption.WRITE);
        channels.put(segmentStart, channel);
        segments.add(segmentStart);
        return channel;
    }

    private Path segmentPath(long segmentStart) {
        return dir.resolve(FILE_PREFIX + segmentStart + "-"
                + (segmentStart + OP_SEQ_PER_FILE - 1) + ".log");
    }

    private static long segmentStart(long opSeq) {
        return ((opSeq - 1) / OP_SEQ_PER_FILE) * OP_SEQ_PER_FILE + 1;
    }

    /** 解析 {@code order-opseq-<start>-<end>.log}；不是本类文件返回 -1。 */
    private static long segmentStartOf(Path path) {
        String name = path.getFileName().toString();
        if (!name.startsWith(FILE_PREFIX) || !name.endsWith(".log")) {
            return -1;
        }
        String range = name.substring(FILE_PREFIX.length(), name.length() - ".log".length());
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
            throw new IllegalStateException("unexpected order index segment name: " + path);
        }
        return start;
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer, long position)
            throws IOException {
        long current = position;
        while (buffer.hasRemaining()) {
            current += channel.write(buffer, current);
        }
    }

    private static boolean readFully(FileChannel channel, ByteBuffer buffer, long position)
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
}
