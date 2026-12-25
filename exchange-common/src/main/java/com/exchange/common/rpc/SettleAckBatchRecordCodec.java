package com.exchange.common.rpc;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Order update 线程在每个 update 入站批次执行结束后发出的 settle ack 批次记录：确认本批中
 * 实际出现的 {@code CANCEL}/{@code FREEZE_ACK} 原始消息类型已消费到该批次的批次序列号。
 *
 * <p>该记录发到独立的 {@code order.settle-ack-stream}（默认 3102），由 WAL 模块的
 * {@code wal-settle-ack-consumer} 订阅消费并更新 consumed 实时变量；它不是业务消息，
 * 不写 WAL 文件，也不路由到下游。同一条 Aeron 消息可以合并多个
 * {@code (orderSlot, msgType, sequence)} 条目。</p>
 *
 * <pre>
 * record := magic:int("SACK") | version:short(1) | flags:short(0) | count:int
 *           | count × (orderSlot:int | msgType:byte | sequence:long)
 * </pre>
 *
 * <p>所有多字节整数为大端。{@code msgType}：1=CANCEL、2=FREEZE_ACK。</p>
 */
public final class SettleAckBatchRecordCodec {

    /** "SACK"：Settle Ack batch record。 */
    public static final int MAGIC = 0x5341434B;
    public static final short VERSION = 1;
    public static final int HEADER_LENGTH = 4 + 2 + 2 + 4;
    public static final int ENTRY_LENGTH = 4 + 1 + 8;
    /** 防御性上限；正常一条 update 批次最多产生两个条目。 */
    public static final int MAX_ENTRIES = 4_096;

    /** settle ack 覆盖的原始 update 入站消息类型。 */
    public enum MsgType {
        CANCEL(1),
        FREEZE_ACK(2);

        private final byte code;

        MsgType(int code) {
            this.code = (byte) code;
        }

        public byte code() {
            return code;
        }

        public static MsgType fromCode(byte code) {
            for (MsgType type : values()) {
                if (type.code == code) {
                    return type;
                }
            }
            throw new IllegalArgumentException("invalid settle ack msgType: " + code);
        }
    }

    /** 一条已消费确认：Order Slot、原始消息类型、该批次的批次序列号。 */
    public record Entry(int orderSlot, MsgType msgType, long sequence) {
        public Entry {
            if (orderSlot < 0) {
                throw new IllegalArgumentException("orderSlot must be >= 0: " + orderSlot);
            }
            if (msgType == null) {
                throw new IllegalArgumentException("msgType must not be null");
            }
            if (sequence <= 0L) {
                throw new IllegalArgumentException("sequence must be > 0: " + sequence);
            }
        }
    }

    /** 一条 settle ack 批次记录：非空、按 (orderSlot,msgType) 去重的条目列表。 */
    public record Record(List<Entry> entries) {
        public Record {
            if (entries == null || entries.isEmpty()) {
                throw new IllegalArgumentException("settle ack entries must not be empty");
            }
            if (entries.size() > MAX_ENTRIES) {
                throw new IllegalArgumentException(
                        "too many settle ack entries: " + entries.size());
            }
            List<Entry> copy = new ArrayList<>(entries.size());
            Set<Key> seen = new HashSet<>();
            for (Entry entry : entries) {
                if (entry == null) {
                    throw new IllegalArgumentException("settle ack entry must not be null");
                }
                if (!seen.add(new Key(entry.orderSlot(), entry.msgType()))) {
                    throw new IllegalArgumentException(
                            "duplicate settle ack entry: orderSlot=" + entry.orderSlot()
                                    + " msgType=" + entry.msgType());
                }
                copy.add(entry);
            }
            copy.sort(Comparator.comparingInt(Entry::orderSlot)
                    .thenComparingInt(entry -> entry.msgType().code()));
            entries = List.copyOf(copy);
        }
    }

    private SettleAckBatchRecordCodec() {
    }

    public static byte[] encode(Record record) {
        if (record == null) {
            throw new IllegalArgumentException("record must not be null");
        }
        List<Entry> entries = record.entries();
        byte[] bytes = new byte[HEADER_LENGTH + entries.size() * ENTRY_LENGTH];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putShort((short) 0);
        out.putInt(entries.size());
        for (Entry entry : entries) {
            out.putInt(entry.orderSlot());
            out.put(entry.msgType().code());
            out.putLong(entry.sequence());
        }
        return bytes;
    }

    public static byte[] encode(List<Entry> entries) {
        return encode(new Record(entries));
    }

    public static Record decode(byte[] payload) {
        if (payload == null
                || payload.length < HEADER_LENGTH + ENTRY_LENGTH) {
            throw new IllegalArgumentException(
                    "settle ack batch record too short: "
                            + (payload == null ? 0 : payload.length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid settle ack batch record magic: 0x"
                                + Integer.toHexString(magic));
            }
            short version = in.getShort();
            if (version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported settle ack batch record version: " + version);
            }
            short flags = in.getShort();
            if (flags != 0) {
                throw new IllegalArgumentException(
                        "unsupported settle ack batch record flags: " + flags);
            }
            int count = in.getInt();
            if (count < 1 || count > MAX_ENTRIES) {
                throw new IllegalArgumentException(
                        "invalid settle ack batch record count: " + count);
            }
            long expectedLength = (long) HEADER_LENGTH + (long) count * ENTRY_LENGTH;
            if (expectedLength != payload.length) {
                throw new IllegalArgumentException(
                        "invalid settle ack batch record length: expected="
                                + expectedLength + " actual=" + payload.length);
            }
            List<Entry> entries = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                int orderSlot = in.getInt();
                MsgType msgType = MsgType.fromCode(in.get());
                long sequence = in.getLong();
                entries.add(new Entry(orderSlot, msgType, sequence));
            }
            return new Record(entries);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("settle ack batch record truncated", e);
        }
    }

    /** 是否可能是 settle ack 批次记录；只检查前 4 字节魔数。 */
    public static boolean isRecord(byte[] payload) {
        return payload != null
                && payload.length >= Integer.BYTES
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }

    private record Key(int orderSlot, MsgType msgType) {
    }
}
