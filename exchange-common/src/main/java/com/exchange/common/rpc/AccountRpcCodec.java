package com.exchange.common.rpc;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;

/** Order <-> Account service wire codec (compact binary, request/response). */
public final class AccountRpcCodec {

    public static final byte TYPE_FREEZE = 1;
    public static final byte TYPE_RELEASE = 2;
    public static final byte TYPE_SETTLE = 3;

    public record Request(
            byte type,
            long accountId,
            long orderId,
            long freezeId,
            int symbolId,
            byte side,
            long price,
            long quantity,
            long tradeId,
            long takerOrderId,
            long makerOrderId,
            long takerAccountId,
            long makerAccountId,
            byte takerSide) {
    }

    private AccountRpcCodec() {
    }

    public static byte[] encodeFreeze(
            long accountId, long orderId, long freezeId, int symbolId, byte side, long price, long quantity) {
        return encode(out -> {
            out.writeByte(TYPE_FREEZE);
            out.writeLong(accountId);
            out.writeLong(orderId);
            out.writeLong(freezeId);
            out.writeInt(symbolId);
            out.writeByte(side);
            out.writeLong(price);
            out.writeLong(quantity);
        });
    }

    public static byte[] encodeRelease(long accountId, long orderId) {
        return encode(out -> {
            out.writeByte(TYPE_RELEASE);
            out.writeLong(accountId);
            out.writeLong(orderId);
        });
    }

    public static byte[] encodeSettle(
            long tradeId,
            int symbolId,
            long takerOrderId,
            long makerOrderId,
            long takerAccountId,
            long makerAccountId,
            long price,
            long quantity,
            byte takerSide) {
        return encode(out -> {
            out.writeByte(TYPE_SETTLE);
            out.writeLong(tradeId);
            out.writeInt(symbolId);
            out.writeLong(takerOrderId);
            out.writeLong(makerOrderId);
            out.writeLong(takerAccountId);
            out.writeLong(makerAccountId);
            out.writeLong(price);
            out.writeLong(quantity);
            out.writeByte(takerSide);
        });
    }

    public static Request decode(byte[] payload) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            byte type = in.readByte();
            if (type == TYPE_FREEZE) {
                return new Request(type, in.readLong(), in.readLong(), in.readLong(), in.readInt(),
                        in.readByte(), in.readLong(), in.readLong(), 0L, 0L, 0L, 0L, 0L, (byte) 0);
            }
            if (type == TYPE_RELEASE) {
                return new Request(type, in.readLong(), in.readLong(), 0L, 0, (byte) 0,
                        0L, 0L, 0L, 0L, 0L, 0L, 0L, (byte) 0);
            }
            if (type == TYPE_SETTLE) {
                long tradeId = in.readLong();
                int symbolId = in.readInt();
                long takerOrderId = in.readLong();
                long makerOrderId = in.readLong();
                long takerAccountId = in.readLong();
                long makerAccountId = in.readLong();
                long price = in.readLong();
                long quantity = in.readLong();
                byte takerSide = in.readByte();
                return new Request(type, 0L, 0L, 0L, symbolId, (byte) 0, price, quantity,
                        tradeId, takerOrderId, makerOrderId, takerAccountId, makerAccountId, takerSide);
            }
            throw new IllegalArgumentException("unknown account rpc type: " + type);
        } catch (IOException e) {
            throw new IllegalArgumentException("failed to decode account rpc payload", e);
        }
    }

    public static byte[] encodeResult(byte result) {
        return new byte[] {result};
    }

    public static byte decodeResult(byte[] payload) {
        if (payload == null || payload.length != 1) {
            throw new IllegalArgumentException("invalid account rpc result length");
        }
        return payload[0];
    }

    private interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    private static byte[] encode(Writer writer) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                writer.write(out);
            }
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to encode account rpc payload", e);
        }
    }
}