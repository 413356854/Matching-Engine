package com.exchange.common.rpc;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.api.TradeFill;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/** Gateway <-> Order service wire codec (compact binary, request/response). */
public final class OrderRpcCodec {

    public static final byte TYPE_SUBMIT = 1;
    public static final byte TYPE_CANCEL = 2;

    public record CancelRequest(long orderId, long accountId, int symbolId) {
    }

    private OrderRpcCodec() {
    }

    public static byte[] encodeSubmit(OrderRequest request) {
        return encode(out -> {
            out.writeByte(TYPE_SUBMIT);
            out.writeLong(request.orderId());
            out.writeLong(request.accountId());
            out.writeInt(request.symbolId());
            out.writeByte(request.side());
            out.writeByte(request.orderType());
            out.writeLong(request.price());
            out.writeLong(request.quantity());
            out.writeUTF(request.clientOrderId() == null ? "" : request.clientOrderId());
            out.writeLong(request.timestamp());
        });
    }

    public static byte[] encodeCancel(long orderId, long accountId, int symbolId) {
        return encode(out -> {
            out.writeByte(TYPE_CANCEL);
            out.writeLong(orderId);
            out.writeLong(accountId);
            out.writeInt(symbolId);
        });
    }

    public static byte[] encodeResult(OrderResult result) {
        return encode(out -> {
            out.writeBoolean(result.accepted());
            out.writeByte(result.reason());
            out.writeLong(result.orderId());
            out.writeLong(result.accountId());
            out.writeInt(result.symbolId());
            out.writeByte(result.side());
            out.writeLong(result.price());
            out.writeLong(result.quantity());
            out.writeLong(result.filledQuantity());
            out.writeLong(result.remainingQuantity());
            out.writeByte(result.status());
            out.writeInt(result.trades().size());
            for (TradeFill trade : result.trades()) {
                out.writeLong(trade.tradeId());
                out.writeInt(trade.symbolId());
                out.writeLong(trade.price());
                out.writeLong(trade.quantity());
                out.writeLong(trade.takerOrderId());
                out.writeLong(trade.makerOrderId());
                out.writeByte(trade.takerSide());
            }
        });
    }

    public static OrderRequest decodeSubmit(byte[] payload) {
        return read(payload, in -> {
            if (in.readByte() != TYPE_SUBMIT) {
                throw new IllegalArgumentException("not a submit request");
            }
            return new OrderRequest(
                    in.readLong(), in.readLong(), in.readInt(), in.readByte(), in.readByte(),
                    in.readLong(), in.readLong(), in.readUTF(), in.readLong());
        });
    }

    public static CancelRequest decodeCancel(byte[] payload) {
        return read(payload, in -> {
            if (in.readByte() != TYPE_CANCEL) {
                throw new IllegalArgumentException("not a cancel request");
            }
            return new CancelRequest(in.readLong(), in.readLong(), in.readInt());
        });
    }

    public static OrderResult decodeResult(byte[] payload) {
        return read(payload, in -> {
            boolean accepted = in.readBoolean();
            byte reason = in.readByte();
            long orderId = in.readLong();
            long accountId = in.readLong();
            int symbolId = in.readInt();
            byte side = in.readByte();
            long price = in.readLong();
            long quantity = in.readLong();
            long filled = in.readLong();
            long remaining = in.readLong();
            byte status = in.readByte();
            int tradeCount = in.readInt();
            List<TradeFill> trades = new ArrayList<>(tradeCount);
            for (int i = 0; i < tradeCount; i++) {
                trades.add(new TradeFill(
                        in.readLong(), in.readInt(), in.readLong(), in.readLong(),
                        in.readLong(), in.readLong(), in.readByte()));
            }
            return new OrderResult(
                    accepted, reason, orderId, accountId, symbolId, side, price, quantity,
                    filled, remaining, status, trades);
        });
    }

    private interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    private interface Reader<T> {
        T read(DataInputStream in) throws IOException;
    }

    private static byte[] encode(Writer writer) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(128);
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                writer.write(out);
            }
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to encode order rpc payload", e);
        }
    }

    private static <T> T read(byte[] payload, Reader<T> reader) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            return reader.read(in);
        } catch (IOException e) {
            throw new IllegalArgumentException("failed to decode order rpc payload", e);
        }
    }
}