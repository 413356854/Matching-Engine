package com.exchange.common.rpc;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;

/**
 * Account 单条命令编解码：Order Slot 把一次消息集产出的命令先收集为列表，再通过
 * {@link AccountCommandBatchCodec} 批次送入 Account Freeze/Settle WAL 队列
 * （{@code 3100}/{@code 3101}）。WAL 拆出批次中的原始单条命令后，沿用本格式写入 WAL 文件并
 * 分发到 Account Slot 命令队列（{@code 2000 + slot}）。
 *
 * <p>Account 只处理余额：所有命令都携带计算好的币种账户和金额。{@code orderId}/{@code tradeId}
 * 只作为回执关联与资金流水引用随消息传递，Account 不把它们保存为状态。</p>
 *
 * <ul>
 *   <li>Account Freeze WAL 3100：{@code FREEZE}（冻结指定币种账户金额）与 {@code RELEASE}
 *       （解冻调用方指定的币种账户金额）；</li>
 *   <li>Account Settle WAL 3101：{@code SETTLE_FILL}（一个用户的扣冻结 + 入账，币种账户/金额由
 *       Order 计算）与 {@code DEPOSIT}（admin 充值，回执走 {@code 2100+slot}）。</li>
 * </ul>
 *
 * <p>只有冻结需要回执（见 {@link OrderIngressCodec.FreezeAck}）；释放与结算执行后不回执。</p>
 *
 * <p><b>轻量路由头：</b>WAL account consumer 只需要命令类型（判断 FREEZE 以维护水位）和
 * {@code userId}（计算目标 Account Slot），不需要完整字段。因此提供
 * {@link #type(byte[])} 与 {@link #userId(byte[])} 直接按大端字节读取，不创建
 * {@link ByteArrayInputStream}/{@link DataInputStream} 或 {@code Command} 对象；完整校验/
 * 解码仍由 Account Slot 调用 {@link #decode(byte[])} 完成。FREEZE/RELEASE/SETTLE_FILL 的
 * {@code userId} 位于偏移 {@value #USER_ID_OFFSET}，DEPOSIT 因多一个 correlationId 位于
 * 偏移 {@value #DEPOSIT_USER_ID_OFFSET}；若调整字段布局必须同步修改偏移与测试。</p>
 */
public final class AccountCommandCodec {

    public static final byte TYPE_FREEZE = 1;
    public static final byte TYPE_RELEASE = 2;
    public static final byte TYPE_SETTLE_FILL = 3;
    public static final byte TYPE_DEPOSIT = 4;

    /** 路由头中类型字节的偏移。 */
    public static final int TYPE_OFFSET = 0;
    /** FREEZE / RELEASE / SETTLE_FILL 的 userId 偏移（类型 1 字节之后）。 */
    public static final int USER_ID_OFFSET = 1;
    /** DEPOSIT 的 userId 偏移（类型 1 字节 + correlationId 8 字节之后）。 */
    public static final int DEPOSIT_USER_ID_OFFSET = 1 + Long.BYTES;

    /** {@code SETTLE_FILL} 单条命令编码后的固定字节数。 */
    public static final int SETTLE_FILL_LENGTH =
            1 + Long.BYTES + Long.BYTES + Long.BYTES
                    + Integer.BYTES + Long.BYTES + Integer.BYTES + Long.BYTES;
    /** {@code FREEZE} 单条命令编码后的固定字节数。 */
    public static final int FREEZE_LENGTH =
            1 + Long.BYTES + Long.BYTES + Long.BYTES
                    + Integer.BYTES + Integer.BYTES + Long.BYTES;
    /** {@code RELEASE} 单条命令编码后的固定字节数。 */
    public static final int RELEASE_LENGTH =
            1 + Long.BYTES + Long.BYTES + Integer.BYTES + Long.BYTES;
    /** {@code DEPOSIT} 单条命令编码后的固定字节数：type + correlationId + userId + accountId + amount。 */
    public static final int DEPOSIT_LENGTH =
            1 + Long.BYTES + Long.BYTES + Integer.BYTES + Long.BYTES;
    private static final int DEPOSIT_MIN_LENGTH = DEPOSIT_LENGTH;

    /** Account Slot 入口命令（sealed，便于 Worker 分派）。 */
    public sealed interface Command permits Freeze, Release, SettleFill, Deposit {
    }

    /**
     * 冻结请求：币种账户与金额由 Order 计算；{@code symbolId} 仅用于把冻结回执路由回 Order Slot。
     *
     * <p><b>可变性约定：</b>为配合 Order insert lane 出站批次的对象复用，本类型为可变类
     * （字段全部为原始类型）：insert lane 从 per-lane 池取用并原地 {@link #set}，批次编码/
     * 发送完成后整批归还；非池化路径仍可通过 6 参构造创建独立实例，需要跨调用保留请使用
     * {@link #copy()}。与 {@link SettleFill} 的可变约定保持一致。</p>
     */
    public static final class Freeze implements Command {
        private long userId;
        private long orderId;
        private long freezeId;
        private int symbolId;
        private int accountId;
        private long amount;

        /** 供对象池预分配的空实例；使用前必须调用 {@link #set} 或使用 6 参构造。 */
        public Freeze() {
        }

        public Freeze(
                long userId,
                long orderId,
                long freezeId,
                int symbolId,
                int accountId,
                long amount) {
            set(userId, orderId, freezeId, symbolId, accountId, amount);
        }

        /** 原地覆盖全部字段（对象池复用）；返回 {@code this} 便于链式调用。 */
        public Freeze set(
                long userId,
                long orderId,
                long freezeId,
                int symbolId,
                int accountId,
                long amount) {
            this.userId = userId;
            this.orderId = orderId;
            this.freezeId = freezeId;
            this.symbolId = symbolId;
            this.accountId = accountId;
            this.amount = amount;
            return this;
        }

        /** 复制当前字段为独立实例（需要长期持有记录引用时使用）。 */
        public Freeze copy() {
            return new Freeze(userId, orderId, freezeId, symbolId, accountId, amount);
        }

        public long userId() {
            return userId;
        }

        public long orderId() {
            return orderId;
        }

        public long freezeId() {
            return freezeId;
        }

        public int symbolId() {
            return symbolId;
        }

        public int accountId() {
            return accountId;
        }

        public long amount() {
            return amount;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Freeze that)) {
                return false;
            }
            return userId == that.userId
                    && orderId == that.orderId
                    && freezeId == that.freezeId
                    && symbolId == that.symbolId
                    && accountId == that.accountId
                    && amount == that.amount;
        }

        @Override
        public int hashCode() {
            return Objects.hash(userId, orderId, freezeId, symbolId, accountId, amount);
        }

        @Override
        public String toString() {
            return "Freeze[userId=" + userId
                    + ", orderId=" + orderId
                    + ", freezeId=" + freezeId
                    + ", symbolId=" + symbolId
                    + ", accountId=" + accountId
                    + ", amount=" + amount + ']';
        }
    }

    /** 解冻请求：币种账户与金额由 Order 计算，Account 不查询订单记录。 */
    public record Release(
            long userId, long orderId, int accountId, long amount) implements Command {
    }

    /**
     * 单账户成交结算：先扣减 {@code debitAccountId} 的冻结金额，再给
     * {@code creditAccountId} 增加可用余额。
     *
     * <p><b>可变性约定：</b>为配合 Order update lane 出站批次与 Account Slot 解码热路径的对象
     * 复用，本类型为可变类（字段全部为原始类型）：Order update lane 从 per-lane 池取用并原地
     * {@link #set}，批次编码/发送完成后整批归还；Account Slot 逐条复用单个实例解码（
     * {@link AccountCommandCodec#decodeSettleFillInto}）后立即消费。池化路径对象仅在其批次或
     * 单条 dispatch 内有效；非池化路径仍可通过 7 参构造创建独立实例，需要跨调用保留请使用
     * {@link #copy()}。</p>
     */
    public static final class SettleFill implements Command {
        private long userId;
        private long tradeId;
        private long orderId;
        private int debitAccountId;
        private long debitAmount;
        private int creditAccountId;
        private long creditAmount;

        /** 供对象池/复用解码预分配的空实例；使用前必须调用 {@link #set} 或使用 7 参构造。 */
        public SettleFill() {
        }

        public SettleFill(
                long userId,
                long tradeId,
                long orderId,
                int debitAccountId,
                long debitAmount,
                int creditAccountId,
                long creditAmount) {
            set(userId, tradeId, orderId, debitAccountId, debitAmount,
                    creditAccountId, creditAmount);
        }

        /** 原地覆盖全部字段（对象池/复用解码）；返回 {@code this} 便于链式调用。 */
        public SettleFill set(
                long userId,
                long tradeId,
                long orderId,
                int debitAccountId,
                long debitAmount,
                int creditAccountId,
                long creditAmount) {
            this.userId = userId;
            this.tradeId = tradeId;
            this.orderId = orderId;
            this.debitAccountId = debitAccountId;
            this.debitAmount = debitAmount;
            this.creditAccountId = creditAccountId;
            this.creditAmount = creditAmount;
            return this;
        }

        /** 复制当前字段为独立实例（需要长期持有记录引用时使用）。 */
        public SettleFill copy() {
            return new SettleFill(
                    userId, tradeId, orderId, debitAccountId, debitAmount,
                    creditAccountId, creditAmount);
        }

        public long userId() {
            return userId;
        }

        public long tradeId() {
            return tradeId;
        }

        public long orderId() {
            return orderId;
        }

        public int debitAccountId() {
            return debitAccountId;
        }

        public long debitAmount() {
            return debitAmount;
        }

        public int creditAccountId() {
            return creditAccountId;
        }

        public long creditAmount() {
            return creditAmount;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof SettleFill that)) {
                return false;
            }
            return userId == that.userId
                    && tradeId == that.tradeId
                    && orderId == that.orderId
                    && debitAccountId == that.debitAccountId
                    && debitAmount == that.debitAmount
                    && creditAccountId == that.creditAccountId
                    && creditAmount == that.creditAmount;
        }

        @Override
        public int hashCode() {
            return Objects.hash(userId, tradeId, orderId, debitAccountId,
                    debitAmount, creditAccountId, creditAmount);
        }

        @Override
        public String toString() {
            return "SettleFill[userId=" + userId
                    + ", tradeId=" + tradeId
                    + ", orderId=" + orderId
                    + ", debitAccountId=" + debitAccountId
                    + ", debitAmount=" + debitAmount
                    + ", creditAccountId=" + creditAccountId
                    + ", creditAmount=" + creditAmount + ']';
        }
    }

    /** Admin 充值：直接指定用户的币种账户 {@code accountId}，correlationId 用于匹配 admin 应答。 */
    public record Deposit(long correlationId, long userId, int accountId, long amount)
            implements Command {
    }

    /** 充值回执。 */
    public record DepositAck(long correlationId, byte result, int accountId, long available) {
    }

    private AccountCommandCodec() {
    }

    /** 命令所属账户（userId）：WAL 模块按此计算 Account Slot。 */
    public static long userId(Command command) {
        return switch (command) {
            case Freeze freeze -> freeze.userId();
            case Release release -> release.userId();
            case SettleFill settleFill -> settleFill.userId();
            case Deposit deposit -> deposit.userId();
        };
    }

    /**
     * 只读取命令类型字节并校验为四种已定义类型之一；不解析后续字段、不分配对象。
     * 用于 WAL/入口路由的快速路径。
     */
    public static byte type(byte[] payload) {
        return type(payload, 0, payload == null ? 0 : payload.length);
    }

    /** 切片版本：只读 {@code src[offset, offset + length)} 的类型字节，不分配对象。 */
    public static byte type(byte[] src, int offset, int length) {
        if (src == null || offset < 0 || length <= TYPE_OFFSET
                || offset > src.length - length) {
            throw new IllegalArgumentException(
                    "account command payload is empty: " + (src == null ? 0 : length));
        }
        byte type = src[offset + TYPE_OFFSET];
        if (type != TYPE_FREEZE && type != TYPE_RELEASE
                && type != TYPE_SETTLE_FILL && type != TYPE_DEPOSIT) {
            throw new IllegalArgumentException("unknown account command type: " + type);
        }
        return type;
    }

    /**
     * 只读取命令所属账户 {@code userId}（大端 long），不解析其余字段、不分配对象。
     * 调用方通常先用 {@link #type(byte[])} 校验消息类型；本方法仍校验类型与最小长度。
     */
    public static long userId(byte[] payload) {
        return userId(payload, 0, payload == null ? 0 : payload.length);
    }

    /** 切片版本：只读 {@code src[offset, offset + length)} 的 userId，不分配对象。 */
    public static long userId(byte[] src, int offset, int length) {
        byte type = type(src, offset, length);
        return switch (type) {
            case TYPE_FREEZE -> {
                requireMinLength(src, offset, length, FREEZE_LENGTH, "freeze");
                yield readLong(src, offset + USER_ID_OFFSET);
            }
            case TYPE_RELEASE -> {
                requireMinLength(src, offset, length, RELEASE_LENGTH, "release");
                yield readLong(src, offset + USER_ID_OFFSET);
            }
            case TYPE_SETTLE_FILL -> {
                requireMinLength(src, offset, length, SETTLE_FILL_LENGTH, "settle fill");
                yield readLong(src, offset + USER_ID_OFFSET);
            }
            case TYPE_DEPOSIT -> {
                requireMinLength(src, offset, length, DEPOSIT_MIN_LENGTH, "deposit");
                yield readLong(src, offset + DEPOSIT_USER_ID_OFFSET);
            }
            default -> throw new IllegalArgumentException("unknown account command type: " + type);
        };
    }

    private static void requireMinLength(
            byte[] src, int offset, int length, int minLength, String kind) {
        if (length < minLength) {
            throw new IllegalArgumentException(
                    "account command payload too short: kind=" + kind
                            + ", length=" + length + ", min=" + minLength);
        }
    }

    private static long readLong(byte[] payload, int offset) {
        return ((long) (payload[offset] & 0xFF) << 56)
                | ((long) (payload[offset + 1] & 0xFF) << 48)
                | ((long) (payload[offset + 2] & 0xFF) << 40)
                | ((long) (payload[offset + 3] & 0xFF) << 32)
                | ((long) (payload[offset + 4] & 0xFF) << 24)
                | ((long) (payload[offset + 5] & 0xFF) << 16)
                | ((long) (payload[offset + 6] & 0xFF) << 8)
                | (payload[offset + 7] & 0xFF);
    }

    private static int readInt(byte[] payload, int offset) {
        return ((payload[offset] & 0xFF) << 24)
                | ((payload[offset + 1] & 0xFF) << 16)
                | ((payload[offset + 2] & 0xFF) << 8)
                | (payload[offset + 3] & 0xFF);
    }

    public static byte[] encodeFreeze(
            long userId, long orderId, long freezeId, int symbolId, int accountId, long amount) {
        byte[] bytes = new byte[FREEZE_LENGTH];
        writeFreeze(bytes, 0, userId, orderId, freezeId, symbolId, accountId, amount);
        return bytes;
    }

    /**
     * 把一条 {@code FREEZE} 直接写入大端字节数组；供单条编码与
     * {@link AccountCommandBatchCodec#encodeFreezeCommands} 批次编码共用，保证线格式一致。
     * 返回写入结束位置。
     */
    static int writeFreeze(
            byte[] target,
            int offset,
            long userId,
            long orderId,
            long freezeId,
            int symbolId,
            int accountId,
            long amount) {
        int p = offset;
        target[p++] = TYPE_FREEZE;
        BigEndianBytes.putLong(target, p, userId);
        p += Long.BYTES;
        BigEndianBytes.putLong(target, p, orderId);
        p += Long.BYTES;
        BigEndianBytes.putLong(target, p, freezeId);
        p += Long.BYTES;
        BigEndianBytes.putInt(target, p, symbolId);
        p += Integer.BYTES;
        BigEndianBytes.putInt(target, p, accountId);
        p += Integer.BYTES;
        BigEndianBytes.putLong(target, p, amount);
        return p + Long.BYTES;
    }

    public static byte[] encodeRelease(
            long userId, long orderId, int accountId, long amount) {
        byte[] bytes = new byte[RELEASE_LENGTH];
        writeRelease(bytes, 0, userId, orderId, accountId, amount);
        return bytes;
    }

    /**
     * 把一条 {@code RELEASE} 直接写入大端字节数组；供单条编码与
     * {@link AccountCommandBatchCodec#encodeFreezeCommands} 批次编码共用，保证线格式一致。
     * 返回写入结束位置。
     */
    static int writeRelease(
            byte[] target,
            int offset,
            long userId,
            long orderId,
            int accountId,
            long amount) {
        int p = offset;
        target[p++] = TYPE_RELEASE;
        BigEndianBytes.putLong(target, p, userId);
        p += Long.BYTES;
        BigEndianBytes.putLong(target, p, orderId);
        p += Long.BYTES;
        BigEndianBytes.putInt(target, p, accountId);
        p += Integer.BYTES;
        BigEndianBytes.putLong(target, p, amount);
        return p + Long.BYTES;
    }

    public static byte[] encodeSettleFill(
            long userId,
            long tradeId,
            long orderId,
            int debitAccountId,
            long debitAmount,
            int creditAccountId,
            long creditAmount) {
        byte[] bytes = new byte[SETTLE_FILL_LENGTH];
        writeSettleFill(bytes, 0, userId, tradeId, orderId,
                debitAccountId, debitAmount, creditAccountId, creditAmount);
        return bytes;
    }

    /**
     * 把一条 {@code SETTLE_FILL} 直接写入大端字节数组；供单条编码与
     * {@link AccountCommandBatchCodec#encodeSettleFills} 批次编码共用，保证线格式一致。
     * 返回写入结束位置。
     */
    static int writeSettleFill(
            byte[] target,
            int offset,
            long userId,
            long tradeId,
            long orderId,
            int debitAccountId,
            long debitAmount,
            int creditAccountId,
            long creditAmount) {
        int p = offset;
        target[p++] = TYPE_SETTLE_FILL;
        BigEndianBytes.putLong(target, p, userId);
        p += Long.BYTES;
        BigEndianBytes.putLong(target, p, tradeId);
        p += Long.BYTES;
        BigEndianBytes.putLong(target, p, orderId);
        p += Long.BYTES;
        BigEndianBytes.putInt(target, p, debitAccountId);
        p += Integer.BYTES;
        BigEndianBytes.putLong(target, p, debitAmount);
        p += Long.BYTES;
        BigEndianBytes.putInt(target, p, creditAccountId);
        p += Integer.BYTES;
        BigEndianBytes.putLong(target, p, creditAmount);
        return p + Long.BYTES;
    }

    public static byte[] encodeDeposit(long correlationId, long userId, int accountId, long amount) {
        return encode(out -> {
            out.writeByte(TYPE_DEPOSIT);
            out.writeLong(correlationId);
            out.writeLong(userId);
            out.writeInt(accountId);
            out.writeLong(amount);
        });
    }

    public static Command decode(byte[] payload) {
        return decode(payload, 0, payload == null ? 0 : payload.length);
    }

    /**
     * 切片版本：直接从 {@code src[offset, offset + length)} 下标读取字段，不创建
     * {@code ByteArrayInputStream}/{@code DataInputStream}、不拷贝 payload。供 Account Slot
     * 对入站信封复用缓冲做零拷贝视图解码。
     */
    public static Command decode(byte[] src, int offset, int length) {
        if (src == null || offset < 0 || length <= TYPE_OFFSET
                || offset > src.length - length) {
            throw new IllegalArgumentException(
                    "account command payload is empty: " + (src == null ? 0 : length));
        }
        byte type = src[offset + TYPE_OFFSET];
        return switch (type) {
            case TYPE_FREEZE -> {
                requireMinLength(src, offset, length, FREEZE_LENGTH, "freeze");
                yield new Freeze(
                        readLong(src, offset + 1),
                        readLong(src, offset + 9),
                        readLong(src, offset + 17),
                        readInt(src, offset + 25),
                        readInt(src, offset + 29),
                        readLong(src, offset + 33));
            }
            case TYPE_RELEASE -> {
                requireMinLength(src, offset, length, RELEASE_LENGTH, "release");
                yield new Release(
                        readLong(src, offset + 1),
                        readLong(src, offset + 9),
                        readInt(src, offset + 17),
                        readLong(src, offset + 21));
            }
            case TYPE_SETTLE_FILL -> {
                requireMinLength(src, offset, length, SETTLE_FILL_LENGTH, "settle fill");
                yield new SettleFill(
                        readLong(src, offset + 1),
                        readLong(src, offset + 9),
                        readLong(src, offset + 17),
                        readInt(src, offset + 25),
                        readLong(src, offset + 29),
                        readInt(src, offset + 37),
                        readLong(src, offset + 41));
            }
            case TYPE_DEPOSIT -> {
                requireMinLength(src, offset, length, DEPOSIT_MIN_LENGTH, "deposit");
                yield new Deposit(
                        readLong(src, offset + 1),
                        readLong(src, offset + 9),
                        readInt(src, offset + 17),
                        readLong(src, offset + 21));
            }
            default -> throw new IllegalArgumentException("unknown account command type: " + type);
        };
    }

    /**
     * 把一条 {@code SETTLE_FILL} 解码到调用方提供的复用对象（Account Slot 热路径：逐条解码后
     * 立即消费、单实例复用，零分配）。类型不是 SETTLE_FILL 或数据截断时抛
     * {@link IllegalArgumentException}。
     */
    public static void decodeSettleFillInto(
            byte[] src, int offset, int length, SettleFill target) {
        if (target == null) {
            throw new IllegalArgumentException("target must not be null");
        }
        if (src == null || offset < 0 || length <= TYPE_OFFSET
                || offset > src.length - length) {
            throw new IllegalArgumentException(
                    "account command payload is empty: " + (src == null ? 0 : length));
        }
        byte type = src[offset + TYPE_OFFSET];
        if (type != TYPE_SETTLE_FILL) {
            throw new IllegalArgumentException(
                    "account command is not settle fill: type=" + type);
        }
        requireMinLength(src, offset, length, SETTLE_FILL_LENGTH, "settle fill");
        target.set(
                readLong(src, offset + 1),
                readLong(src, offset + 9),
                readLong(src, offset + 17),
                readInt(src, offset + 25),
                readLong(src, offset + 29),
                readInt(src, offset + 37),
                readLong(src, offset + 41));
    }

    public static byte[] encodeDepositAck(long correlationId, byte result, int accountId, long available) {
        return encode(out -> {
            out.writeLong(correlationId);
            out.writeByte(result);
            out.writeInt(accountId);
            out.writeLong(available);
        });
    }

    public static DepositAck decodeDepositAck(byte[] payload) {
        return read(payload, in -> new DepositAck(in.readLong(), in.readByte(), in.readInt(), in.readLong()));
    }

    private interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    private interface Reader<T> {
        T read(DataInputStream in) throws IOException;
    }

    private static byte[] encode(Writer writer) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(96);
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                writer.write(out);
            }
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to encode account command", e);
        }
    }

    private static <T> T read(byte[] payload, Reader<T> reader) {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        try (DataInputStream stream = in) {
            return reader.read(stream);
        } catch (IOException e) {
            throw new IllegalArgumentException("failed to decode account command", e);
        }
    }
}
