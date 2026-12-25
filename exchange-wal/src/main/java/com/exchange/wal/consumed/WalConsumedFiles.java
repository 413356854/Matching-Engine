package com.exchange.wal.consumed;

import com.exchange.wal.MessageWalFiles;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.WalCorruptionException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * 旧版按 WAL 文件/Slot 保存的 consumed 检查点格式，仅保留用于首次升级时的只读迁移基线。
 * 运行时读写与恢复已改用单一 {@link WalConsumedCommitLog}；新代码不得再写入这些文件。
 *
 * {@code consumed} 检查点文件的位置、枚举与读取工具。
 *
 * <p>检查点与对应 WAL 文件位于同一 Slot 目录，文件名为 WAL 文件去掉 {@code .bin}
 * 后追加 {@code .consumed}，例如 {@code order-0-wal-1-1000.bin} 对应
 * {@code order-0-wal-1-1000.consumed}。检查点的字节格式见
 * {@link WalConsumedCheckpointCodec}。</p>
 *
 * <p>WAL 根目录下另有固定名 {@code consumed.latest}：由 tracker 每秒覆盖写一次的全部
 * consumed 实时进度快照，线格式见 {@link WalConsumedSnapshotCodec}。它不绑定 WAL 文件
 * 序列号，主要保存没有主 WAL 文件的 settle ack 通道进度。</p>
 */
@Deprecated
public final class WalConsumedFiles {

    public static final String SUFFIX = ".consumed";
    public static final String LATEST_FILE_NAME = "consumed.latest";
    private static final Pattern NAME = Pattern.compile(
            "^(order|account)-(\\d+)-wal-(\\d+)-(\\d+)\\.consumed$");

    private WalConsumedFiles() {
    }

    /** 固定名（不带编号）的 consumed 实时快照路径。 */
    public static Path latestPath(Path root) {
        if (root == null) {
            throw new IllegalArgumentException("root must not be null");
        }
        return root.resolve(LATEST_FILE_NAME);
    }

    /** 一个 WAL 文件对应的 consumed 检查点路径。 */
    public static Path path(
            Path root, MessageWalKind kind, int slot, long from, long to) {
        if (root == null) {
            throw new IllegalArgumentException("root must not be null");
        }
        if (kind == null) {
            throw new IllegalArgumentException("kind must not be null");
        }
        if (from < 1L || to < from) {
            throw new IllegalArgumentException(
                    "invalid consumed checkpoint range: " + from + ".." + to);
        }
        return MessageWalFiles.slotDir(root, kind, slot).resolve(
                kind.directoryName() + "-" + slot + "-wal-" + from + "-" + to + SUFFIX);
    }

    /** 某个 WAL 根目录下全部 consumed 检查点（按 kind、slot、from 排序）。 */
    public static List<Path> files(Path root) {
        if (root == null) {
            throw new IllegalArgumentException("root must not be null");
        }
        if (!Files.isDirectory(root)) {
            return List.of();
        }
        List<Path> result = new ArrayList<>();
        for (MessageWalKind kind : MessageWalKind.values()) {
            Path kindDir = root.resolve(kind.directoryName());
            if (!Files.isDirectory(kindDir)) {
                continue;
            }
            List<Integer> slots = new ArrayList<>();
            try (Stream<Path> directories = Files.list(kindDir)) {
                directories.filter(Files::isDirectory).forEach(dir -> {
                    String name = dir.getFileName().toString();
                    if (!name.isEmpty() && name.chars().allMatch(Character::isDigit)) {
                        try {
                            slots.add(Integer.parseInt(name));
                        } catch (NumberFormatException ignored) {
                            // 超出 int 的目录名不是 WAL Slot 目录。
                        }
                    }
                });
            } catch (IOException e) {
                throw new UncheckedIOException(
                        "failed to list WAL consumed checkpoint directories: " + kindDir, e);
            }
            slots.sort(Integer::compareTo);
            for (int slot : slots) {
                result.addAll(files(root, kind, slot));
            }
        }
        return List.copyOf(result);
    }

    /** 某个 Slot 的全部 consumed 检查点（按 from 升序）。 */
    public static List<Path> files(Path root, MessageWalKind kind, int slot) {
        if (root == null) {
            throw new IllegalArgumentException("root must not be null");
        }
        if (kind == null) {
            throw new IllegalArgumentException("kind must not be null");
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        Path dir = MessageWalFiles.slotDir(root, kind, slot);
        if (!Files.isDirectory(dir)) {
            return List.of();
        }
        record Listed(Path path, long from, long to) {
        }
        List<Listed> listed = new ArrayList<>();
        try (Stream<Path> entries = Files.list(dir)) {
            entries.filter(Files::isRegularFile).forEach(path -> {
                NameParts parts = parseName(path.getFileName().toString());
                if (parts != null && parts.kind == kind && parts.slot == slot) {
                    listed.add(new Listed(path, parts.from, parts.to));
                }
            });
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "failed to list WAL consumed checkpoint files: " + dir, e);
        }
        listed.sort(Comparator.comparingLong(Listed::from)
                .thenComparingLong(Listed::to)
                .thenComparing(item -> item.path().getFileName().toString()));
        return listed.stream().map(Listed::path).toList();
    }

    /**
     * 读取一个检查点并校验其文件名（kind/slot/from/to）与内容一致。
     *
     * @throws WalCorruptionException 文件内容、CRC 或文件名元数据不匹配
     */
    public static WalConsumedCheckpoint read(Path file) {
        if (file == null) {
            throw new IllegalArgumentException("file must not be null");
        }
        NameParts parts = parseName(file.getFileName().toString());
        if (parts == null) {
            throw new IllegalArgumentException(
                    "not a WAL consumed checkpoint file: " + file);
        }
        byte[] bytes;
        try {
            bytes = Files.readAllBytes(file);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "failed to read WAL consumed checkpoint: " + file, e);
        }
        WalConsumedCheckpoint checkpoint;
        try {
            checkpoint = WalConsumedCheckpointCodec.decode(bytes);
        } catch (IllegalArgumentException e) {
            throw new WalCorruptionException(
                    "WAL consumed checkpoint corruption: file=" + file
                            + " reason=" + e.getMessage(), e);
        }
        if (checkpoint.walKind() != parts.kind
                || checkpoint.slotSource() != parts.slot
                || checkpoint.fromSequence() != parts.from
                || checkpoint.toSequence() != parts.to) {
            throw new WalCorruptionException(
                    "WAL consumed checkpoint metadata does not match file name: file=" + file
                            + " kind=" + checkpoint.walKind()
                            + " slot=" + checkpoint.slotSource()
                            + " range=" + checkpoint.fromSequence() + ".."
                            + checkpoint.toSequence());
        }
        return checkpoint;
    }

    /** 原子覆盖写固定名 consumed 实时快照（完整当前进度列表）。 */
    public static void writeLatestSnapshot(
            Path root, List<WalConsumedProgress> progress) {
        writeAtomically(
                latestPath(root), WalConsumedSnapshotCodec.encode(progress));
    }

    /**
     * 读取 {@code consumed.latest}；文件尚未产生（服务刚启动、还未到首个一秒快照）时返回空表。
     *
     * @throws WalCorruptionException 快照内容/CRC 不合法
     */
    public static List<WalConsumedProgress> readLatestSnapshot(Path root) {
        Path file = latestPath(root);
        if (!Files.exists(file)) {
            return List.of();
        }
        byte[] bytes;
        try {
            bytes = Files.readAllBytes(file);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "failed to read WAL consumed latest snapshot: " + file, e);
        }
        try {
            return WalConsumedSnapshotCodec.decode(bytes);
        } catch (IllegalArgumentException e) {
            throw new WalCorruptionException(
                    "WAL consumed latest snapshot corruption: file=" + file
                            + " reason=" + e.getMessage(), e);
        }
    }

    /** 原子写文件：先写同目录唯一临时文件，再原子移动覆盖目标。 */
    static void writeAtomically(Path target, byte[] bytes) {
        Path temp = null;
        try {
            Files.createDirectories(target.getParent());
            temp = target.resolveSibling(
                    target.getFileName() + ".tmp." + ProcessHandle.current().pid()
                            + "." + System.nanoTime());
            Files.write(
                    temp,
                    bytes,
                    StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE);
            try {
                Files.move(
                        temp,
                        target,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "failed to write WAL consumed checkpoint: " + target, e);
        } finally {
            if (temp != null) {
                try {
                    Files.deleteIfExists(temp);
                } catch (IOException ignored) {
                    // best effort cleanup
                }
            }
        }
    }

    /**
     * 重启回放用：合并全部 numbered consumed 检查点与固定名 {@code consumed.latest}，
     * 每个 {@code (slotSource, msgType)} 通道取
     * 已出现过的最大 sequence。合并结果即“检查点覆盖到的最远进度”；最后检查点之后的
     * WAL 尾部由 {@link WalConsumedRecovery#recoverSlot} 补齐。
     */
    public static List<WalConsumedProgress> loadProgress(Path root) {
        Map<Channel, WalConsumedProgress> merged = new LinkedHashMap<>();
        for (Path file : files(root)) {
            for (WalConsumedProgress progress : read(file).progress()) {
                Channel channel = new Channel(progress.slotSource(), progress.msgType());
                merged.merge(channel, progress, (left, right) ->
                        left.sequence() >= right.sequence() ? left : right);
            }
        }
        for (WalConsumedProgress progress : readLatestSnapshot(root)) {
            Channel channel = new Channel(progress.slotSource(), progress.msgType());
            merged.merge(channel, progress, (left, right) ->
                    left.sequence() >= right.sequence() ? left : right);
        }
        List<WalConsumedProgress> result = new ArrayList<>(merged.values());
        result.sort(WalConsumedProgress.ORDER);
        return List.copyOf(result);
    }

    /**
     * 从全部 v2 ACCOUNT .consumed 检查点恢复每个 Account Slot 独立的 applied 水位，逐字段取
     * 已出现过的最大值。旧 v1 检查点没有 applied 段，返回全 0；已经丢失的 applied 只会
     * 保守偏小，后续按回放语义重发。损坏由调用方决定是否降级为全 0。
     */
    public static WalAppliedWatermarks loadApplied(
            Path root, int orderSlots, int accountSlots) {
        WalAppliedWatermarks applied =
                new WalAppliedWatermarks(orderSlots, accountSlots);
        for (Path file : files(root)) {
            WalConsumedCheckpoint checkpoint = read(file);
            if (checkpoint.walKind() == MessageWalKind.ACCOUNT) {
                applied.restore(checkpoint.slotSource(), checkpoint.accountApplied());
            }
        }
        return applied;
    }

    private static NameParts parseName(String name) {
        Matcher matcher = NAME.matcher(name);
        if (!matcher.matches()) {
            return null;
        }
        try {
            MessageWalKind kind = matcher.group(1).equals("order")
                    ? MessageWalKind.ORDER : MessageWalKind.ACCOUNT;
            int slot = Integer.parseInt(matcher.group(2));
            long from = Long.parseLong(matcher.group(3));
            long to = Long.parseLong(matcher.group(4));
            if (slot < 0 || from < 1L || to < from) {
                return null;
            }
            return new NameParts(kind, slot, from, to);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private record NameParts(MessageWalKind kind, int slot, long from, long to) {
    }

    private record Channel(int slotSource, WalConsumedMsgType msgType) {
    }
}
