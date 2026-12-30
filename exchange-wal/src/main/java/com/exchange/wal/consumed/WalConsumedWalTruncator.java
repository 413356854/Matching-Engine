package com.exchange.wal.consumed;

import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.wal.MessageWalFiles;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalReader;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.WalCorruptionException;
import com.exchange.wal.WalFiles;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * 按全局 consumed 提交快照截断某个 Slot 的 WAL。
 *
 * <p>这是新提交协议的恢复入口：{@code consumed.commit} 是唯一提交证明。对每个 WAL 批次
 * sequence 从 1 开始扫描，直到全局快照中该 Slot 的已提交边界：</p>
 * <ul>
 *   <li>超过已提交边界的批次、文件全部删除，属于未提交尾部，等待来源重放；</li>
 *   <li>已提交边界内的文件缺失、断号、内容类型与提交快照不一致，抛
 *       {@link WalCorruptionException}，绝不倒回去删除 commit 记录；</li>
 *   <li>历史 {@code LEGACY_MESSAGE} 不计入通道进度，但属于有效 WAL 前缀。</li>
 * </ul>
 */
public final class WalConsumedWalTruncator {

    private WalConsumedWalTruncator() {
    }

    /**
     * 截断到全局提交边界，并返回已提交前缀中 ORDER_INSERT 帧里 NEW_ORDER 的最大 orderId
     * （用于重启后订单号自增生成器继续取号；ACCOUNT 或无新单时返回 0）。
     *
     * @param committed 该 Slot 所有普通 WAL 通道的已提交值（未出现的通道按 0）
     */
    public static long truncateToCommitted(
            Path root,
            MessageWalKind kind,
            int slot,
            Map<WalConsumedMsgType, Long> committed) {
        if (root == null || kind == null || committed == null) {
            throw new IllegalArgumentException("root/kind/committed must not be null");
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        Map<WalConsumedMsgType, Long> expected = new EnumMap<>(WalConsumedMsgType.class);
        for (WalConsumedMsgType type : WalConsumedMsgType.values()) {
            if (!type.walFileBacked()) {
                continue;
            }
            if (type.walKind() == kind) {
                long value = committed.getOrDefault(type, 0L);
                if (value < 0L) {
                    throw new IllegalArgumentException(
                            "negative committed sequence: " + type + "=" + value);
                }
                expected.put(type, value);
            } else if (committed.getOrDefault(type, 0L) != 0L) {
                throw new IllegalArgumentException(
                        "committed channel " + type + " does not belong to " + kind);
            }
        }
        long committedSeq = 0L;
        for (long value : expected.values()) {
            committedSeq = Math.max(committedSeq, value);
        }
        final long committedBoundary = committedSeq;
        List<MessageWalFiles.FileRange> files = MessageWalFiles.files(root, kind, slot);
        if (committedSeq == 0L) {
            deleteAll(files);
            return 0L;
        }
        if (files.isEmpty()) {
            throw new WalCorruptionException(
                    "committed WAL prefix is missing: kind=" + kind + " slot=" + slot
                            + " committedSeq=" + committedSeq);
        }

        final long[] maxOrderId = {0L};
        MessageWalReader reader = new MessageWalReader(root, kind, slot);
        Map<WalConsumedMsgType, Long> observed = new EnumMap<>(WalConsumedMsgType.class);
        long[] expectedSeq = {1L};
        Path boundaryFile = null;
        long boundaryEnd = -1L;
        int boundaryIndex = -1;
        for (int index = 0; index < files.size() && boundaryFile == null; index++) {
            MessageWalFiles.FileRange range = files.get(index);
            if (range.from() != expectedSeq[0]) {
                throw new WalCorruptionException(
                        "WAL prefix gap before committed boundary: kind=" + kind
                                + " slot=" + slot + " expected=" + expectedSeq[0]
                                + " actual=" + range.from() + " file=" + range.path());
            }
            try {
                reader.scanBatchesWithOffsets(
                        range.path(), 0L, true,
                        (batch, start, end) -> {
                            long sequence = batch.sequence();
                            if (sequence != expectedSeq[0]) {
                                throw new WalCorruptionException(
                                        "WAL prefix non-contiguous at committed boundary: kind="
                                                + kind + " slot=" + slot + " expected="
                                                + expectedSeq[0] + " actual=" + sequence
                                                + " file=" + range.path());
                            }
                            if (sequence > committedBoundary) {
                                throw StopScan.INSTANCE;
                            }
                            if (batch.typeSource() == WalBatchRecord.TypeSource.LEGACY_MESSAGE) {
                                // legacy 帧没有 consumed 通道，但仍是有效 WAL 前缀。
                            } else {
                                WalConsumedMsgType channel = WalConsumedMsgType
                                        .fromBatchTypeSource(batch.typeSource());
                                if (channel.walKind() != kind) {
                                    throw new WalCorruptionException(
                                            "WAL prefix kind mismatch at committed boundary: kind="
                                                    + kind + " slot=" + slot
                                                    + " msgType=" + batch.typeSource());
                                }
                                observed.merge(channel, sequence, Math::max);
                                if (kind == MessageWalKind.ORDER
                                        && batch.typeSource()
                                                == WalBatchRecord.TypeSource.ORDER_INSERT) {
                                    scanMaxNewOrderId(batch, maxOrderId);
                                }
                            }
                            if (sequence == committedBoundary) {
                                throw new FoundBoundary(range.path(), end);
                            }
                            expectedSeq[0] = sequence + 1L;
                        });
            } catch (FoundBoundary found) {
                boundaryFile = found.file();
                boundaryEnd = found.endOffset();
                boundaryIndex = index;
                expectedSeq[0] = committedSeq + 1L;
                break;
            } catch (StopScan ignored) {
                // scan callback 的防守分支；正常会在 committedSeq 处抛 FoundBoundary。
            }
            // 如果一个文件扫描完仍未到 committedSeq，expectedSeq 是最后一个实际批次 + 1；
            // 下一份文件 from 必须与它相等（不能按文件名的 to 跳过空洞）。
        }
        if (boundaryFile == null) {
            throw new WalCorruptionException(
                    "WAL prefix shorter than committed boundary: kind=" + kind
                            + " slot=" + slot + " committedSeq=" + committedSeq
                            + " observedLast=" + (expectedSeq[0] - 1L));
        }
        for (Map.Entry<WalConsumedMsgType, Long> entry : expected.entrySet()) {
            long actual = observed.getOrDefault(entry.getKey(), 0L);
            long wanted = entry.getValue();
            if (actual != wanted) {
                throw new WalCorruptionException(
                        "WAL prefix channel does not match consumed commit: kind=" + kind
                                + " slot=" + slot + " channel=" + entry.getKey()
                                + " committed=" + wanted + " observed=" + actual);
            }
        }
        WalFiles.truncate(boundaryFile, boundaryEnd);
        for (int index = boundaryIndex + 1; index < files.size(); index++) {
            deleteQuietly(files.get(index).path());
        }
        return maxOrderId[0];
    }

    private static void scanMaxNewOrderId(WalBatchRecord batch, long[] maxOrderId) {
        for (byte[] payload : batch.records()) {
            if (payload != null
                    && payload.length >= OrderIngressCodec.NEW_ORDER_ORDER_ID_OFFSET + Long.BYTES
                    && payload[OrderIngressCodec.ROUTING_TYPE_OFFSET]
                            == OrderIngressCodec.TYPE_NEW_ORDER) {
                long orderId = OrderIngressCodec.newOrderOrderId(payload);
                if (orderId > maxOrderId[0]) {
                    maxOrderId[0] = orderId;
                }
            }
        }
    }

    private static void deleteAll(List<MessageWalFiles.FileRange> files) {
        for (MessageWalFiles.FileRange file : files) {
            deleteQuietly(file.path());
        }
    }

    private static void deleteQuietly(Path file) {
        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to delete uncommitted WAL tail: " + file, e);
        }
    }

    private static final class StopScan extends RuntimeException {
        private static final StopScan INSTANCE = new StopScan();
    }

    private static final class FoundBoundary extends RuntimeException {
        private final Path file;
        private final long endOffset;

        private FoundBoundary(Path file, long endOffset) {
            super(null, null, false, false);
            this.file = file;
            this.endOffset = endOffset;
        }

        private Path file() {
            return file;
        }

        private long endOffset() {
            return endOffset;
        }
    }
}
