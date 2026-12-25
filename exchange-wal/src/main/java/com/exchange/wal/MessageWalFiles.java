package com.exchange.wal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * 队列消息 WAL 的文件命名/路径工具。
 *
 * <p>文件布局（{@code root} 为 WAL 根目录，例如 {@code ./data/wal}）：</p>
 * <pre>
 *   order/&lt;slot&gt;/order-&lt;slot&gt;-wal-&lt;from&gt;-&lt;to&gt;.bin
 *   account/&lt;slot&gt;/account-&lt;slot&gt;-wal-&lt;from&gt;-&lt;to&gt;.bin
 * </pre>
 * <p>例如 {@code order/0/order-0-wal-1-1000.bin} 表示 Order Slot 0 的第 1~1000 个
 * {@link WalBatchRecord} 批次记录（一个批次一个序列号）。每个文件固定容纳
 * {@link #DEFAULT_BATCH_RECORDS_PER_FILE} 个批次记录（1000）；批次记录是不可拆分的最小
 * 写入单元，写满 1000 个批次记录后滚动到下一个文件。</p>
 */
public final class MessageWalFiles {

    /** 每个 WAL 文件容纳的批次记录数：1000。 */
    public static final long DEFAULT_BATCH_RECORDS_PER_FILE = 1_000L;
    /** 兼容旧名称：现在语义为每个文件的批次记录数（1000）。 */
    public static final long DEFAULT_MESSAGES_PER_FILE = DEFAULT_BATCH_RECORDS_PER_FILE;

    /** 单个 WAL 文件的范围（文件名中的 from/to）。 */
    public record FileRange(Path path, long from, long to) {
    }

    private MessageWalFiles() {
    }

    public static Path slotDir(Path root, MessageWalKind kind, int slot) {
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        return root.resolve(kind.directoryName()).resolve(Integer.toString(slot));
    }

    public static Path filePath(
            Path root, MessageWalKind kind, int slot, long from, long to) {
        if (from < 1L || to < from) {
            throw new IllegalArgumentException("invalid WAL file range: " + from + ".." + to);
        }
        String base = kind.directoryName() + "-" + slot + "-wal-" + from + "-" + to + ".bin";
        return slotDir(root, kind, slot).resolve(base);
    }

    /** 列出某 Slot 的全部 WAL 文件（按 from 升序）。 */
    public static List<FileRange> files(Path root, MessageWalKind kind, int slot) {
        Path dir = slotDir(root, kind, slot);
        if (!Files.isDirectory(dir)) {
            return List.of();
        }
        Pattern pattern = Pattern.compile(
                "^" + Pattern.quote(kind.directoryName() + "-" + slot + "-wal-")
                        + "(\\d+)-(\\d+)\\.bin$");
        try (Stream<Path> stream = Files.list(dir)) {
            List<FileRange> ranges = new ArrayList<>();
            stream.forEach(path -> {
                String name = path.getFileName().toString();
                Matcher matcher = pattern.matcher(name);
                if (matcher.matches()) {
                    long from = Long.parseLong(matcher.group(1));
                    long to = Long.parseLong(matcher.group(2));
                    ranges.add(new FileRange(path, from, to));
                }
            });
            ranges.sort(Comparator.comparingLong(FileRange::from));
            return ranges;
        } catch (IOException e) {
            throw new UncheckedIOException("failed to list WAL files: " + dir, e);
        }
    }

    /** 解析文件名中的范围；不是该 Slot 的 WAL 文件时抛出异常。 */
    public static FileRange rangeOf(Path file, MessageWalKind kind, int slot) {
        String name = file.getFileName().toString();
        Pattern pattern = Pattern.compile(
                "^" + Pattern.quote(kind.directoryName() + "-" + slot + "-wal-")
                        + "(\\d+)-(\\d+)\\.bin$");
        Matcher matcher = pattern.matcher(name);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("not a slot message WAL file: " + file);
        }
        return new FileRange(
                file, Long.parseLong(matcher.group(1)), Long.parseLong(matcher.group(2)));
    }
}
