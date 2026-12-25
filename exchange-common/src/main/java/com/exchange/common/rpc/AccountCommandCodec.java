package com.exchange.common.rpc;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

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
     */
    public record Freeze(
            long userId,
            long orderId,
            long freezeId,
            int symbolId,
            int accountId,
            long amount) implements Command {
    }

    /** 解冻请求：币种账户与金额由 Order 计算，Account 不查询订单记录。 */
    public record Release(
            long userId, long orderId, int accountId, long amount) implements Command {
    }

    /**
     * 单账户成交结算：先扣减 {@code debitAccountId} 的冻结金额，再给
     * {@code creditAccountId} 增加可用余额。
     */
    public record SettleFill(
            long userId,
            long tradeId,
            long orderId,
            int debitAccountId,
            long debitAmount,
            int creditAccountId,
            long creditAmount) implements Command {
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
        if (payload == null || payload.length <= TYPE_OFFSET) {
            throw new IllegalArgumentException(
                    "account command payload is empty: "
                            + (payload == null ? 0 : payload.length));
        }
        byte type = payload[TYPE_OFFSET];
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
        if (payload == null || payload.length <= TYPE_OFFSET) {
            throw new IllegalArgumentException(
                    "account command payload is empty: "
                            + (payload == null ? 0 : payload.length));
        }
        byte type = payload[TYPE_OFFSET];
        return switch (type) {
            case TYPE_FREEZE -> {
                requireMinLength(payload, FREEZE_LENGTH, "freeze");
                yield readLong(payload, USER_ID_OFFSET);
            }
            case TYPE_RELEASE -> {
                requireMinLength(payload, RELEASE_LENGTH, "release");
                yield readLong(payload, USER_ID_OFFSET);
            }
            case TYPE_SETTLE_FILL -> {
                requireMinLength(payload, SETTLE_FILL_LENGTH, "settle fill");
                yield readLong(payload, USER_ID_OFFSET);
            }
            case TYPE_DEPOSIT -> {
                requireMinLength(payload, DEPOSIT_MIN_LENGTH, "deposit");
                yield readLong(payload, DEPOSIT_USER_ID_OFFSET);
            }
            default -> throw new IllegalArgumentException("unknown account command type: " + type);
        };
    }

    private static void requireMinLength(byte[] payload, int minLength, String kind) {
        if (payload.length < minLength) {
            throw new IllegalArgumentException(
                    "account command payload too short: kind=" + kind
                            + ", length=" + payload.length + ", min=" + minLength);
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

    public static byte[] encodeFreeze(
            long userId, long orderId, long freezeId, int symbolId, int accountId, long amount) {
        byte[] bytes = new byte[FREEZE_LENGTH];
        writeFreeze(
                ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN),
                userId, orderId, freezeId, symbolId, accountId, amount);
        return bytes;
    }

    /**
     * 把一条 {@code FREEZE} 直接写入大端缓冲区；供单条编码与
     * {@link AccountCommandBatchCodec#encodeFreezeCommands} 批次编码共用，保证线格式一致。
     */
    static void writeFreeze(
            ByteBuffer out,
            long userId,
            long orderId,
            long freezeId,
            int symbolId,
            int accountId,
            long amount) {
        out.put(TYPE_FREEZE);
        out.putLong(userId);
        out.putLong(orderId);
        out.putLong(freezeId);
        out.putInt(symbolId);
        out.putInt(accountId);
        out.putLong(amount);
    }

    public static byte[] encodeRelease(
            long userId, long orderId, int accountId, long amount) {
        byte[] bytes = new byte[RELEASE_LENGTH];
        writeRelease(
                ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN),
                userId, orderId, accountId, amount);
        return bytes;
    }

    /**
     * 把一条 {@code RELEASE} 直接写入大端缓冲区；供单条编码与
     * {@link AccountCommandBatchCodec#encodeFreezeCommands} 批次编码共用，保证线格式一致。
     */
    static void writeRelease(
            ByteBuffer out,
            long userId,
            long orderId,
            int accountId,
            long amount) {
        out.put(TYPE_RELEASE);
        out.putLong(userId);
        out.putLong(orderId);
        out.putInt(accountId);
        out.putLong(amount);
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
        writeSettleFill(
                ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN),
                userId, tradeId, orderId,
                debitAccountId, debitAmount, creditAccountId, creditAmount);
        return bytes;
    }

    /**
     * 把一条 {@code SETTLE_FILL} 直接写入大端缓冲区；供单条编码与
     * {@link AccountCommandBatchCodec#encodeSettleFills} 批次编码共用，保证线格式一致。
     */
    static void writeSettleFill(
            ByteBuffer out,
            long userId,
            long tradeId,
            long orderId,
            int debitAccountId,
            long debitAmount,
            int creditAccountId,
            long creditAmount) {
        out.put(TYPE_SETTLE_FILL);
        out.putLong(userId);
        out.putLong(tradeId);
        out.putLong(orderId);
        out.putInt(debitAccountId);
        out.putLong(debitAmount);
        out.putInt(creditAccountId);
        out.putLong(creditAmount);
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
        return read(payload, in -> {
            byte type = in.readByte();
            return switch (type) {
                case TYPE_FREEZE -> new Freeze(
                        in.readLong(), in.readLong(), in.readLong(), in.readInt(),
                        in.readInt(), in.readLong());
                case TYPE_RELEASE -> new Release(
                        in.readLong(), in.readLong(), in.readInt(), in.readLong());
                case TYPE_SETTLE_FILL -> new SettleFill(
                        in.readLong(), in.readLong(), in.readLong(), in.readInt(),
                        in.readLong(), in.readInt(), in.readLong());
                case TYPE_DEPOSIT -> new Deposit(
                        in.readLong(), in.readLong(), in.readInt(), in.readLong());
                default -> throw new IllegalArgumentException("unknown account command type: " + type);
            };
        });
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
