package com.exchange.wal.consumed;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.zip.CRC32C;

/**
 * 全局 consumed 提交快照的载荷格式（大端）：
 *
 * <pre>
 * magic:int("WCCM") | version:short(2) | flags:short(0)
 *   | commitSeq:long | progressCount:int
 *   | progressCount × (slotSource:int | msgType:byte | sequence:long)
 *   | accountAppliedCount:int
 *   | accountAppliedCount × (accountSlot:int | accountAppliedSeq:long
 *                           | orderAppliedCount:int
 *                           | orderAppliedCount × (orderSlot:int
 *                                                  | insertApplied:long | updateApplied:long))
 *   | orderDistributedCount:int | orderDistributedCount × long
 *   | accountDistributedCount:int | accountDistributedCount × long
 *   | crc32c:int
 * </pre>
 *
 * <p>version 1 的旧记录在 applied 段后直接是 CRC，没有 distributed 段；解码仍支持
 * version 1，并按 distributed 全 0 处理，下一次写入自动升级为 version 2。</p>
 *
 * <p>该载荷会被 {@link WalConsumedCommitLog} 加上长度前缀按帧追加到同一个
 * {@code consumed.commit} 文件。CRC 只校验本载荷；日志层再校验整帧。</p>
 */
public final class WalConsumedCommitCodec {

    public static final int MAGIC = 0x5743434D; // "WCCM"
    public static final short VERSION = 2;
    public static final short LEGACY_VERSION_1 = 1;
    public static final int HEADER_LENGTH = 4 + 2 + 2 + 8 + 4;
    public static final int PROGRESS_LENGTH = 4 + 1 + 8;
    public static final int APPLIED_ENTRY_LENGTH = 4 + 8 + 8;
    public static final int CRC_LENGTH = Integer.BYTES;
    public static final int MAX_ENTRIES = 100_000;

    private WalConsumedCommitCodec() {
    }

    public static byte[] encode(WalConsumedCommit commit) {
        if (commit == null) {
            throw new IllegalArgumentException("commit must not be null");
        }
        if (commit.progress().size() > MAX_ENTRIES
                || commit.accountApplied().size() > MAX_ENTRIES) {
            throw new IllegalArgumentException("too many WAL consumed commit entries");
        }
        int length = HEADER_LENGTH + commit.progress().size() * PROGRESS_LENGTH
                + Integer.BYTES; // accountAppliedCount
        for (WalAccountAppliedSnapshot applied : commit.accountApplied()) {
            length += Integer.BYTES + Long.BYTES + Integer.BYTES
                    + applied.orderApplied().size() * APPLIED_ENTRY_LENGTH;
        }
        length += Integer.BYTES + commit.orderDistributed().size() * Long.BYTES;
        length += Integer.BYTES + commit.accountDistributed().size() * Long.BYTES;
        length += CRC_LENGTH;
        if (length < 0) {
            throw new IllegalArgumentException("WAL consumed commit too large");
        }
        byte[] bytes = new byte[length];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putShort((short) 0);
        out.putLong(commit.commitSeq());
        out.putInt(commit.progress().size());
        for (WalConsumedProgress item : commit.progress()) {
            out.putInt(item.slotSource());
            out.put(item.msgType().code());
            out.putLong(item.sequence());
        }
        out.putInt(commit.accountApplied().size());
        for (int slot = 0; slot < commit.accountApplied().size(); slot++) {
            WalAccountAppliedSnapshot applied = commit.accountApplied().get(slot);
            out.putInt(slot);
            out.putLong(applied.accountAppliedSeq());
            out.putInt(applied.orderApplied().size());
            for (WalOrderAppliedProgress order : applied.orderApplied()) {
                out.putInt(order.orderSlot());
                out.putLong(order.orderInsertAppliedSeq());
                out.putLong(order.orderUpdateAppliedSeq());
            }
        }
        out.putInt(commit.orderDistributed().size());
        for (long sequence : commit.orderDistributed()) {
            out.putLong(sequence);
        }
        out.putInt(commit.accountDistributed().size());
        for (long sequence : commit.accountDistributed()) {
            out.putLong(sequence);
        }
        CRC32C crc = new CRC32C();
        crc.update(bytes, 0, length - CRC_LENGTH);
        out.putInt((int) crc.getValue());
        return bytes;
    }

    public static WalConsumedCommit decode(byte[] payload) {
        if (payload == null || payload.length < HEADER_LENGTH + CRC_LENGTH) {
            throw new IllegalArgumentException(
                    "WAL consumed commit payload too short: "
                            + (payload == null ? 0 : payload.length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed commit magic: 0x"
                                + Integer.toHexString(magic));
            }
            short version = in.getShort();
            if (version != LEGACY_VERSION_1 && version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported WAL consumed commit version: " + version);
            }
            short flags = in.getShort();
            if (flags != 0) {
                throw new IllegalArgumentException(
                        "unsupported WAL consumed commit flags: " + flags);
            }
            long commitSeq = in.getLong();
            int progressCount = in.getInt();
            if (progressCount < 0 || progressCount > MAX_ENTRIES) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed commit progress count: " + progressCount);
            }
            List<WalConsumedProgress> progress = new ArrayList<>(progressCount);
            Set<Channel> seen = new HashSet<>();
            for (int i = 0; i < progressCount; i++) {
                int slot = in.getInt();
                WalConsumedMsgType msgType = WalConsumedMsgType.fromCode(in.get());
                WalConsumedProgress item =
                        new WalConsumedProgress(slot, msgType, in.getLong());
                if (!seen.add(new Channel(slot, msgType))) {
                    throw new IllegalArgumentException(
                            "duplicate WAL consumed commit progress channel: slot="
                                    + slot + " msgType=" + msgType);
                }
                progress.add(item);
            }
            if (in.remaining() < Integer.BYTES + CRC_LENGTH) {
                throw new IllegalArgumentException(
                        "WAL consumed commit payload truncated before applied section");
            }
            int appliedCount = in.getInt();
            if (appliedCount < 0 || appliedCount > MAX_ENTRIES) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed commit applied count: " + appliedCount);
            }
            List<WalAccountAppliedSnapshot> applied = new ArrayList<>(appliedCount);
            for (int i = 0; i < appliedCount; i++) {
                if (in.remaining() < 4 + 8 + 4 + CRC_LENGTH) {
                    throw new IllegalArgumentException(
                            "WAL consumed commit payload truncated in applied entry");
                }
                int accountSlot = in.getInt();
                if (accountSlot != i) {
                    throw new IllegalArgumentException(
                            "WAL consumed commit applied slots must be dense and ordered: "
                                    + "expected=" + i + " actual=" + accountSlot);
                }
                long accountSeq = in.getLong();
                int orderCount = in.getInt();
                if (orderCount < 0 || orderCount > MAX_ENTRIES
                        || (long) orderCount * APPLIED_ENTRY_LENGTH + CRC_LENGTH
                                > in.remaining()) {
                    throw new IllegalArgumentException(
                            "invalid WAL consumed commit order applied count: " + orderCount);
                }
                List<WalOrderAppliedProgress> orderApplied = new ArrayList<>(orderCount);
                for (int j = 0; j < orderCount; j++) {
                    orderApplied.add(new WalOrderAppliedProgress(
                            in.getInt(), in.getLong(), in.getLong()));
                }
                applied.add(new WalAccountAppliedSnapshot(accountSeq, orderApplied));
            }
            List<Long> orderDistributed = List.of();
            List<Long> accountDistributed = List.of();
            if (version >= VERSION) {
                if (in.remaining() < 2 * Integer.BYTES + CRC_LENGTH) {
                    throw new IllegalArgumentException(
                            "WAL consumed commit payload truncated before distributed section");
                }
                int orderDistributedCount = in.getInt();
                if (orderDistributedCount < 0 || orderDistributedCount > MAX_ENTRIES
                        || (long) orderDistributedCount * Long.BYTES + Integer.BYTES
                                + CRC_LENGTH > in.remaining()) {
                    throw new IllegalArgumentException(
                            "invalid WAL consumed commit order distributed count: "
                                    + orderDistributedCount);
                }
                orderDistributed = new ArrayList<>(orderDistributedCount);
                for (int i = 0; i < orderDistributedCount; i++) {
                    orderDistributed.add(in.getLong());
                }
                int accountDistributedCount = in.getInt();
                if (accountDistributedCount < 0 || accountDistributedCount > MAX_ENTRIES
                        || (long) accountDistributedCount * Long.BYTES + CRC_LENGTH
                                > in.remaining()) {
                    throw new IllegalArgumentException(
                            "invalid WAL consumed commit account distributed count: "
                                    + accountDistributedCount);
                }
                accountDistributed = new ArrayList<>(accountDistributedCount);
                for (int i = 0; i < accountDistributedCount; i++) {
                    accountDistributed.add(in.getLong());
                }
            }
            if (in.remaining() != CRC_LENGTH) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed commit payload length: remaining="
                                + in.remaining());
            }
            int storedCrc = in.getInt();
            CRC32C crc = new CRC32C();
            crc.update(payload, 0, payload.length - CRC_LENGTH);
            if ((int) crc.getValue() != storedCrc) {
                throw new IllegalArgumentException(
                        "WAL consumed commit payload CRC mismatch: expected=0x"
                                + Integer.toHexString(storedCrc) + " actual=0x"
                                + Integer.toHexString((int) crc.getValue()));
            }
            return new WalConsumedCommit(
                    commitSeq, progress, applied, orderDistributed, accountDistributed);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("WAL consumed commit payload truncated", e);
        }
    }

    private record Channel(int slot, WalConsumedMsgType msgType) {
    }
}
