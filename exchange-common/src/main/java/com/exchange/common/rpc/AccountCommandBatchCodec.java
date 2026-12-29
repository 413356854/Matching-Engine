package com.exchange.common.rpc;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Account WAL 入口的批量命令信封：Order Slot insert 线程把新单产出的冻结命令封装成批次
 * 投递到 Account Freeze WAL 队列（3100）；update 线程把解冻（Release）与成交结算
 * （SettleFill）按产出顺序合并封装成批次投递到 Account Settle WAL 队列（3101）。
 *
 * <p>批次内每条命令仍是原本的 {@link AccountCommandCodec} 编码；v2 批次头额外携带产生
 * 该批命令的 Order 来源 {@code (orderSlot, lane, sequence)}，WAL / Account Slot 用于推进
 * 各自独立的 applied 水位。旧 v1 批次（Admin 充值及滚动升级兼容）没有来源信息。</p>
 *
 * <pre>
 * batch v1 := magic:int("ACMB") | version:short(1) | count:int
 *          | count × (payloadLength:int | payload)
 * batch v2 := magic:int("ACMB") | version:short(2)
 *          | sourceOrderSlot:int | sourceLane:byte | sourceSequence:long | count:int
 *          | count × (payloadLength:int | payload)
 * </pre>
 *
 * <p>不带批次头的原始单条 Account 命令仍可由 WAL 兼容接收（例如旧版本进程滚动升级）。</p>
 */
public final class AccountCommandBatchCodec {

    /** "ACMB" */
    public static final int MAGIC = 0x41434D42;
    /** 当前批量信封版本。 */
    public static final short VERSION = 1;
    /** 带 Order 来源进度元数据的批量信封版本。 */
    public static final short SOURCE_VERSION = 2;
    /** 批量信封固定头长度：magic | version | recordCount。 */
    public static final int HEADER_LENGTH = 4 + 2 + 4;
    /** v2 批量信封头长度：magic | version | orderSlot | lane | sequence | recordCount。 */
    public static final int SOURCE_HEADER_LENGTH = 4 + 2 + 4 + 1 + 8 + 4;
    /** 批次内单条命令的头长度：payloadLength。 */
    public static final int RECORD_HEADER_LENGTH = 4;
    /** 单个批次信封最多命令条数（与 Order 出站 1000 条切批一致，保证单条消息 ≤1000 条记录）。 */
    public static final int MAX_RECORDS = BatchLimits.BATCH_MAX_RECORDS;
    /** 单帧最大信封字节数（v2 头 + 1000 条最大命令）。 */
    public static final int MAX_ENVELOPE_LENGTH =
            SOURCE_HEADER_LENGTH + MAX_RECORDS * (RECORD_HEADER_LENGTH
                    + Math.max(AccountCommandCodec.SETTLE_FILL_LENGTH,
                            Math.max(AccountCommandCodec.RELEASE_LENGTH,
                                    AccountCommandCodec.FREEZE_LENGTH)));

    private AccountCommandBatchCodec() {
    }

    /** 产生本批 Account 命令的 Order 来源。 */
    public record Source(int orderSlot, OrderSlotBatchCodec.Lane lane, long sequence) {
        public Source {
            if (orderSlot < 0) {
                throw new IllegalArgumentException("orderSlot must be >= 0: " + orderSlot);
            }
            if (lane == null) {
                throw new IllegalArgumentException("lane must not be null");
            }
            if (sequence < 0L) {
                throw new IllegalArgumentException("sequence must be >= 0: " + sequence);
            }
        }
    }

    /** 解码后的批次：旧 v1 的 source 为 null，v2 必带来源。 */
    public record DecodedBatch(Source source, List<byte[]> commands) {
        public DecodedBatch {
            commands = List.copyOf(commands);
        }
    }


    /**
     * 复用式零拷贝解码视图：只把每条命令在入站 payloadBuffer 中的 {@code (offset, length)}
     * 写入可复用数组，不复制命令字节、不创建 {@code List<byte[]>}/{@link DecodedBatch} 包装。
     * 非线程安全；每个 Account WAL 消费线程持有独立实例并逐消息调用
     * {@link #decode(byte[], int)}。
     */
    public static final class DecodedView {
        private int count;
        private int[] offsets = new int[16];
        private int[] lengths = new int[16];
        private boolean hasSource;
        private int sourceOrderSlot;
        private OrderSlotBatchCodec.Lane sourceLane;
        private long sourceSequence;

        /**
         * 解码 {@code batch[0, length)} 并写入本视图（复用内部数组）；返回 {@code this}。
         * 校验语义与 {@link AccountCommandBatchCodec#decodeBatch(byte[])} 一致。
         */
        public DecodedView decode(byte[] batch, int length) {
            if (batch == null || length < HEADER_LENGTH || length > batch.length) {
                throw new IllegalArgumentException(
                        "account command batch too short: " + (batch == null ? 0 : length));
            }
            count = 0;
            hasSource = false;
            sourceOrderSlot = 0;
            sourceLane = null;
            sourceSequence = 0L;
            int pos = 0;
            int magic = readInt(batch, pos);
            pos += Integer.BYTES;
            short version = readShort(batch, pos);
            pos += Short.BYTES;
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid account command batch magic: 0x" + Integer.toHexString(magic));
            }
            if (version != VERSION && version != SOURCE_VERSION) {
                throw new IllegalArgumentException(
                        "unsupported account command batch version: " + version);
            }
            if (version == SOURCE_VERSION) {
                if (length - pos < Integer.BYTES + 1 + Long.BYTES) {
                    throw new IllegalArgumentException(
                            "account command batch source header truncated");
                }
                int orderSlot = readInt(batch, pos);
                pos += Integer.BYTES;
                byte laneCode = batch[pos++];
                long sequence = readLong(batch, pos);
                pos += Long.BYTES;
                if (orderSlot < 0) {
                    throw new IllegalArgumentException("orderSlot must be >= 0: " + orderSlot);
                }
                OrderSlotBatchCodec.Lane lane = OrderSlotBatchCodec.Lane.fromCode(laneCode);
                if (sequence < 0L) {
                    throw new IllegalArgumentException("sequence must be >= 0: " + sequence);
                }
                hasSource = true;
                sourceOrderSlot = orderSlot;
                sourceLane = lane;
                sourceSequence = sequence;
            }
            if (length - pos < Integer.BYTES) {
                throw new IllegalArgumentException("account command batch truncated");
            }
            int totalCount = readInt(batch, pos);
            pos += Integer.BYTES;
            if (totalCount <= 0 || totalCount > MAX_RECORDS
                    || totalCount > (length - pos) / RECORD_HEADER_LENGTH) {
                throw new IllegalArgumentException(
                        "invalid account command batch count: " + totalCount);
            }
            ensureCapacity(totalCount);
            for (int i = 0; i < totalCount; i++) {
                if (length - pos < RECORD_HEADER_LENGTH) {
                    throw new IllegalArgumentException(
                            "account command batch record header truncated");
                }
                int payloadLength = readInt(batch, pos);
                pos += RECORD_HEADER_LENGTH;
                if (payloadLength < 0 || payloadLength > length - pos) {
                    throw new IllegalArgumentException(
                            "invalid account command payload length: " + payloadLength);
                }
                offsets[i] = pos;
                lengths[i] = payloadLength;
                pos += payloadLength;
            }
            if (pos != length) {
                throw new IllegalArgumentException(
                        "account command batch has trailing bytes: " + (length - pos));
            }
            count = totalCount;
            return this;
        }

        private void ensureCapacity(int needed) {
            if (needed > offsets.length) {
                int capacity = Math.max(needed, offsets.length * 2);
                offsets = Arrays.copyOf(offsets, capacity);
                lengths = Arrays.copyOf(lengths, capacity);
            }
        }

        private static int readInt(byte[] source, int offset) {
            return ((source[offset] & 0xFF) << 24)
                    | ((source[offset + 1] & 0xFF) << 16)
                    | ((source[offset + 2] & 0xFF) << 8)
                    | (source[offset + 3] & 0xFF);
        }

        private static short readShort(byte[] source, int offset) {
            return (short) (((source[offset] & 0xFF) << 8) | (source[offset + 1] & 0xFF));
        }

        private static long readLong(byte[] source, int offset) {
            return ((long) (source[offset] & 0xFF) << 56)
                    | ((long) (source[offset + 1] & 0xFF) << 48)
                    | ((long) (source[offset + 2] & 0xFF) << 40)
                    | ((long) (source[offset + 3] & 0xFF) << 32)
                    | ((long) (source[offset + 4] & 0xFF) << 24)
                    | ((long) (source[offset + 5] & 0xFF) << 16)
                    | ((long) (source[offset + 6] & 0xFF) << 8)
                    | (source[offset + 7] & 0xFF);
        }

        public int count() {
            return count;
        }

        /** 第 {@code index} 条命令在当前解码批次数组中的起始偏移。 */
        public int offset(int index) {
            return offsets[index];
        }

        /** 第 {@code index} 条命令的字节长度。 */
        public int length(int index) {
            return lengths[index];
        }

        /** 是否为带 Order 来源进度的 v2 批次。 */
        public boolean hasSource() {
            return hasSource;
        }

        public int sourceOrderSlot() {
            return sourceOrderSlot;
        }

        public OrderSlotBatchCodec.Lane sourceLane() {
            return sourceLane;
        }

        public long sourceSequence() {
            return sourceSequence;
        }
    }

    private static int putHeader(byte[] target, int offset, Source source, int count) {
        int p = offset;
        BigEndianBytes.putInt(target, p, MAGIC);
        p += Integer.BYTES;
        if (source == null) {
            BigEndianBytes.putShort(target, p, VERSION);
            p += Short.BYTES;
            BigEndianBytes.putInt(target, p, count);
            return p + Integer.BYTES;
        }
        BigEndianBytes.putShort(target, p, SOURCE_VERSION);
        p += Short.BYTES;
        BigEndianBytes.putInt(target, p, source.orderSlot());
        p += Integer.BYTES;
        target[p++] = source.lane().code();
        BigEndianBytes.putLong(target, p, source.sequence());
        p += Long.BYTES;
        BigEndianBytes.putInt(target, p, count);
        return p + Integer.BYTES;
    }

    private static int headerLength(Source source) {
        return source == null ? HEADER_LENGTH : SOURCE_HEADER_LENGTH;
    }

    /**
     * 编码一个非空命令批次。
     *
     * @param commands 按执行顺序排列的原始 Account 命令，不能为空且元素不能为 null
     */
    public static byte[] encode(List<byte[]> commands) {
        return encode(commands, null);
    }

    /** 编码带 Order 来源进度的 v2 Account 命令批次。 */
    public static byte[] encode(List<byte[]> commands, Source source) {
        if (commands == null || commands.isEmpty()) {
            throw new IllegalArgumentException("account command batch must not be empty");
        }
        if (commands.size() > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "account command batch exceeds " + MAX_RECORDS + ": " + commands.size());
        }
        long encodedBytes = headerLength(source);
        for (byte[] command : commands) {
            if (command == null) {
                throw new IllegalArgumentException("account command must not be null");
            }
            encodedBytes += RECORD_HEADER_LENGTH + command.length;
        }
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("account command batch too large: " + encodedBytes);
        }
        byte[] bytes = new byte[(int) encodedBytes];
        int p = putHeader(bytes, 0, source, commands.size());
        for (byte[] command : commands) {
            BigEndianBytes.putInt(bytes, p, command.length);
            p += Integer.BYTES;
            System.arraycopy(command, 0, bytes, p, command.length);
            p += command.length;
        }
        return bytes;
    }

    /**
     * 直接把一组成交结算记录编码为批量命令信封，跳过逐条 {@link AccountCommandCodec#encodeSettleFill}
     * 产生的中间 {@code byte[]}。每条记录的 payload 与单条编码字节完全一致，下游 WAL 解码流程不变。
     *
     * @param fills 按执行顺序排列的成交结算记录，不能为空且元素不能为 null
     */
    public static byte[] encodeSettleFills(List<AccountCommandCodec.SettleFill> fills) {
        return encodeSettleFills(fills, null);
    }

    public static byte[] encodeSettleFills(
            List<AccountCommandCodec.SettleFill> fills, Source source) {
        if (fills == null || fills.isEmpty()) {
            throw new IllegalArgumentException("account command batch must not be empty");
        }
        if (fills.size() > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "account command batch exceeds " + MAX_RECORDS + ": " + fills.size());
        }
        long encodedBytes = headerLength(source)
                + (long) fills.size()
                        * (RECORD_HEADER_LENGTH + AccountCommandCodec.SETTLE_FILL_LENGTH);
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("account command batch too large: " + encodedBytes);
        }
        byte[] bytes = new byte[(int) encodedBytes];
        int p = putHeader(bytes, 0, source, fills.size());
        for (AccountCommandCodec.SettleFill fill : fills) {
            if (fill == null) {
                throw new IllegalArgumentException("account command must not be null");
            }
            BigEndianBytes.putInt(bytes, p, AccountCommandCodec.SETTLE_FILL_LENGTH);
            p += Integer.BYTES;
            p = AccountCommandCodec.writeSettleFill(
                    bytes,
                    p,
                    fill.userId(),
                    fill.tradeId(),
                    fill.orderId(),
                    fill.debitAccountId(),
                    fill.debitAmount(),
                    fill.creditAccountId(),
                    fill.creditAmount());
        }
        return bytes;
    }

    /**
     * 直接把一组解冻/成交结算记录按产出顺序编码为批量命令信封（Account Settle WAL 3101），
     * 跳过逐条 {@link AccountCommandCodec#encodeRelease}/{@link AccountCommandCodec#encodeSettleFill}
     * 产生的中间 {@code byte[]}。列表顺序即命令顺序（Release 与 SettleFill 可混排），
     * 每条记录的 payload 与单条编码字节完全一致，下游 WAL 解码流程不变。
     *
     * @param commands 按执行顺序排列的 {@link AccountCommandCodec.Release} 或
     *                 {@link AccountCommandCodec.SettleFill} 记录，不能为空且元素不能为 null
     */
    public static byte[] encodeSettleCommands(
            List<? extends AccountCommandCodec.Command> commands) {
        return encodeSettleCommands(commands, null);
    }

    public static byte[] encodeSettleCommands(
            List<? extends AccountCommandCodec.Command> commands, Source source) {
        if (commands == null || commands.isEmpty()) {
            throw new IllegalArgumentException("account command batch must not be empty");
        }
        if (commands.size() > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "account command batch exceeds " + MAX_RECORDS + ": " + commands.size());
        }
        int encodedBytes = settleCommandsLength(commands, 0, commands.size(), source);
        byte[] bytes = new byte[encodedBytes];
        encodeSettleCommandsInto(commands, 0, commands.size(), source, bytes);
        return bytes;
    }

    /**
     * 计算 {@code commands[from, to)} 编码为 settle 命令批次的信封长度（不分配）。
     */
    public static int settleCommandsLength(
            List<? extends AccountCommandCodec.Command> commands,
            int from,
            int to,
            Source source) {
        if (commands == null || from < 0 || to > commands.size() || to - from <= 0) {
            throw new IllegalArgumentException("account command batch must not be empty");
        }
        int count = to - from;
        if (count > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "account command batch exceeds " + MAX_RECORDS + ": " + count);
        }
        long encodedBytes = headerLength(source);
        for (int i = from; i < to; i++) {
            AccountCommandCodec.Command command = commands.get(i);
            if (command == null) {
                throw new IllegalArgumentException("account command must not be null");
            }
            encodedBytes += (long) RECORD_HEADER_LENGTH + settleCommandLength(command);
        }
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("account command batch too large: " + encodedBytes);
        }
        return (int) encodedBytes;
    }

    /**
     * 直接把 {@code commands[from, to)} 编码到调用方复用缓冲区（不产生中间数组、不做列表拷贝），
     * 字节与 {@link #encodeSettleCommands(List, Source)} 完全一致；返回写入长度。
     */
    public static int encodeSettleCommandsInto(
            List<? extends AccountCommandCodec.Command> commands,
            int from,
            int to,
            Source source,
            byte[] target) {
        int length = settleCommandsLength(commands, from, to, source);
        if (target == null || target.length < length) {
            throw new IllegalArgumentException(
                    "account command encode buffer too small: need=" + length
                            + " available=" + (target == null ? 0 : target.length));
        }
        int p = putHeader(target, 0, source, to - from);
        for (int i = from; i < to; i++) {
            AccountCommandCodec.Command command = commands.get(i);
            switch (command) {
                case AccountCommandCodec.Release release -> {
                    BigEndianBytes.putInt(target, p, AccountCommandCodec.RELEASE_LENGTH);
                    p += Integer.BYTES;
                    p = AccountCommandCodec.writeRelease(
                            target,
                            p,
                            release.userId(),
                            release.orderId(),
                            release.accountId(),
                            release.amount());
                }
                case AccountCommandCodec.SettleFill fill -> {
                    BigEndianBytes.putInt(target, p, AccountCommandCodec.SETTLE_FILL_LENGTH);
                    p += Integer.BYTES;
                    p = AccountCommandCodec.writeSettleFill(
                            target,
                            p,
                            fill.userId(),
                            fill.tradeId(),
                            fill.orderId(),
                            fill.debitAccountId(),
                            fill.debitAmount(),
                            fill.creditAccountId(),
                            fill.creditAmount());
                }
                default -> throw new IllegalArgumentException(
                        "not a release/settle-fill account command: " + command);
            }
        }
        return length;
    }

    private static int settleCommandLength(AccountCommandCodec.Command command) {
        return switch (command) {
            case AccountCommandCodec.Release release -> AccountCommandCodec.RELEASE_LENGTH;
            case AccountCommandCodec.SettleFill fill -> AccountCommandCodec.SETTLE_FILL_LENGTH;
            default -> throw new IllegalArgumentException(
                    "not a release/settle-fill account command: " + command);
        };
    }

    /**
     * 直接把一组冻结/解冻记录编码为批量命令信封，跳过逐条
     * {@link AccountCommandCodec#encodeFreeze}/{@link AccountCommandCodec#encodeRelease} 产生的
     * 中间 {@code byte[]}。列表顺序即命令顺序，每条记录的 payload 与单条编码字节完全一致，
     * 下游 WAL 解码流程不变。
     *
     * @param commands 按执行顺序排列的 {@link AccountCommandCodec.Freeze} 或
     *                 {@link AccountCommandCodec.Release} 记录，不能为空且元素不能为 null
     */
    public static byte[] encodeFreezeCommands(
            List<? extends AccountCommandCodec.Command> commands) {
        return encodeFreezeCommands(commands, null);
    }

    public static byte[] encodeFreezeCommands(
            List<? extends AccountCommandCodec.Command> commands, Source source) {
        if (commands == null || commands.isEmpty()) {
            throw new IllegalArgumentException("account command batch must not be empty");
        }
        if (commands.size() > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "account command batch exceeds " + MAX_RECORDS + ": " + commands.size());
        }
        int encodedBytes = freezeCommandsLength(commands, 0, commands.size(), source);
        byte[] bytes = new byte[encodedBytes];
        encodeFreezeCommandsInto(commands, 0, commands.size(), source, bytes);
        return bytes;
    }

    /** 计算 {@code commands[from, to)} 编码为 freeze 命令批次的信封长度（不分配）。 */
    public static int freezeCommandsLength(
            List<? extends AccountCommandCodec.Command> commands,
            int from,
            int to,
            Source source) {
        if (commands == null || from < 0 || to > commands.size() || to - from <= 0) {
            throw new IllegalArgumentException("account command batch must not be empty");
        }
        int count = to - from;
        if (count > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "account command batch exceeds " + MAX_RECORDS + ": " + count);
        }
        long encodedBytes = headerLength(source);
        for (int i = from; i < to; i++) {
            AccountCommandCodec.Command command = commands.get(i);
            if (command == null) {
                throw new IllegalArgumentException("account command must not be null");
            }
            encodedBytes += (long) RECORD_HEADER_LENGTH + freezeCommandLength(command);
        }
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("account command batch too large: " + encodedBytes);
        }
        return (int) encodedBytes;
    }

    /**
     * 直接把 {@code commands[from, to)} 编码到调用方复用缓冲区（不产生中间数组、不做列表拷贝），
     * 字节与 {@link #encodeFreezeCommands(List, Source)} 完全一致；返回写入长度。
     */
    public static int encodeFreezeCommandsInto(
            List<? extends AccountCommandCodec.Command> commands,
            int from,
            int to,
            Source source,
            byte[] target) {
        int length = freezeCommandsLength(commands, from, to, source);
        if (target == null || target.length < length) {
            throw new IllegalArgumentException(
                    "account command encode buffer too small: need=" + length
                            + " available=" + (target == null ? 0 : target.length));
        }
        int p = putHeader(target, 0, source, to - from);
        for (int i = from; i < to; i++) {
            AccountCommandCodec.Command command = commands.get(i);
            switch (command) {
                case AccountCommandCodec.Freeze freeze -> {
                    BigEndianBytes.putInt(target, p, AccountCommandCodec.FREEZE_LENGTH);
                    p += Integer.BYTES;
                    p = AccountCommandCodec.writeFreeze(
                            target,
                            p,
                            freeze.userId(),
                            freeze.orderId(),
                            freeze.freezeId(),
                            freeze.symbolId(),
                            freeze.accountId(),
                            freeze.amount());
                }
                case AccountCommandCodec.Release release -> {
                    BigEndianBytes.putInt(target, p, AccountCommandCodec.RELEASE_LENGTH);
                    p += Integer.BYTES;
                    p = AccountCommandCodec.writeRelease(
                            target,
                            p,
                            release.userId(),
                            release.orderId(),
                            release.accountId(),
                            release.amount());
                }
                default -> throw new IllegalArgumentException(
                        "not a freeze/release account command: " + command);
            }
        }
        return length;
    }

    private static int freezeCommandLength(AccountCommandCodec.Command command) {
        return switch (command) {
            case AccountCommandCodec.Freeze freeze -> AccountCommandCodec.FREEZE_LENGTH;
            case AccountCommandCodec.Release release -> AccountCommandCodec.RELEASE_LENGTH;
            default -> throw new IllegalArgumentException(
                    "not a freeze/release account command: " + command);
        };
    }

    /**
     * 解码一个批量命令信封，返回其中的原始 Account 命令（顺序与发送批次一致）。
     * 返回的 byte[] 可直接交给 {@link AccountCommandCodec#decode(byte[])} 或写入 WAL。
     */
    public static List<byte[]> decode(byte[] batch) {
        return decodeBatch(batch).commands();
    }

    /** 解码并保留 v1/v2 来源信息；旧 v1 批次的 {@link DecodedBatch#source()} 为 null。 */
    public static DecodedBatch decodeBatch(byte[] batch) {
        if (batch == null || batch.length < HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "account command batch too short: " + (batch == null ? 0 : batch.length));
        }
        int p = 0;
        int magic = BigEndianBytes.getInt(batch, p);
        p += Integer.BYTES;
        short version = BigEndianBytes.getShort(batch, p);
        p += Short.BYTES;
        if (magic != MAGIC) {
            throw new IllegalArgumentException(
                    "invalid account command batch magic: 0x" + Integer.toHexString(magic));
        }
        if (version != VERSION && version != SOURCE_VERSION) {
            throw new IllegalArgumentException(
                    "unsupported account command batch version: " + version);
        }
        Source source = null;
        if (version == SOURCE_VERSION) {
            if (batch.length - p < Integer.BYTES + 1 + Long.BYTES) {
                throw new IllegalArgumentException(
                        "account command batch source header truncated");
            }
            int orderSlot = BigEndianBytes.getInt(batch, p);
            p += Integer.BYTES;
            byte laneCode = batch[p++];
            long sequence = BigEndianBytes.getLong(batch, p);
            p += Long.BYTES;
            source = new Source(
                    orderSlot, OrderSlotBatchCodec.Lane.fromCode(laneCode), sequence);
        }
        if (batch.length - p < Integer.BYTES) {
            throw new IllegalArgumentException("account command batch truncated");
        }
        int count = BigEndianBytes.getInt(batch, p);
        p += Integer.BYTES;
        if (count <= 0 || count > MAX_RECORDS
                || count > (batch.length - p) / RECORD_HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "invalid account command batch count: " + count);
        }
        List<byte[]> commands = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (batch.length - p < RECORD_HEADER_LENGTH) {
                throw new IllegalArgumentException(
                        "account command batch record header truncated");
            }
            int length = BigEndianBytes.getInt(batch, p);
            p += RECORD_HEADER_LENGTH;
            if (length < 0 || length > batch.length - p) {
                throw new IllegalArgumentException(
                        "invalid account command payload length: " + length);
            }
            byte[] command = new byte[length];
            System.arraycopy(batch, p, command, 0, length);
            p += length;
            commands.add(command);
        }
        if (p != batch.length) {
            throw new IllegalArgumentException(
                    "account command batch has trailing bytes: " + (batch.length - p));
        }
        return new DecodedBatch(source, commands);
    }

    /**
     * 是否为批量命令信封。仅检查固定魔数，版本不匹配的信封会在 {@link #decode(byte[])}
     * 中明确报错，而不会被误当成原始 Account 命令。
     */
    public static boolean isBatch(byte[] payload) {
        return isBatch(payload, payload == null ? 0 : payload.length);
    }

    /** 长度感知版本：只检查 {@code payload[0, length)} 的固定魔数（复用缓冲尾部内容忽略）。 */
    public static boolean isBatch(byte[] payload, int length) {
        return payload != null
                && length >= Integer.BYTES
                && length <= payload.length
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }
}
