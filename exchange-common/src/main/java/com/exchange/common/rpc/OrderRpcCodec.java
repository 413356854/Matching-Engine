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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/** Gateway <-> Order service wire codec (compact binary, request/response). */
public final class OrderRpcCodec {

    public static final byte TYPE_SUBMIT = 1;
    public static final byte TYPE_CANCEL = 2;

    /** 结果体固定字段字节数（不含 trades 列表）。 */
    private static final int RESULT_BODY_FIXED_LENGTH =
            1 + 1 + Long.BYTES + Long.BYTES + Integer.BYTES + 1
                    + Long.BYTES + Long.BYTES + Long.BYTES + Long.BYTES + 1 + Integer.BYTES;
    /** 单笔成交明细编码长度。 */
    private static final int TRADE_FILL_LENGTH =
            Long.BYTES + Integer.BYTES + Long.BYTES + Long.BYTES
                    + Long.BYTES + Long.BYTES + 1;

    public record CancelRequest(long orderId, long userId, int symbolId) {
    }

    private OrderRpcCodec() {
    }

    public static byte[] encodeSubmit(OrderRequest request) {
        return encode(out -> {
            out.writeByte(TYPE_SUBMIT);
            out.writeLong(request.orderId());
            out.writeLong(request.userId());
            out.writeInt(request.symbolId());
            out.writeByte(request.side());
            out.writeByte(request.orderType());
            out.writeLong(request.price());
            out.writeLong(request.quantity());
            out.writeUTF(request.clientOrderId() == null ? "" : request.clientOrderId());
            out.writeLong(request.timestamp());
            // 仅市价买入（amount != 0）追加预算字段，保证限价单线格式向后兼容。
            if (request.amount() != 0L) {
                out.writeLong(request.amount());
            }
        });
    }

    public static byte[] encodeCancel(long orderId, long userId, int symbolId) {
        return encode(out -> {
            out.writeByte(TYPE_CANCEL);
            out.writeLong(orderId);
            out.writeLong(userId);
            out.writeInt(symbolId);
        });
    }

    public static byte[] encodeResult(OrderResult result) {
        long length = resultBodyLength(result);
        if (length > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("order result too large: " + length);
        }
        byte[] bytes = new byte[(int) length];
        writeResult(ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN), result);
        return bytes;
    }

    /** 结果体编码长度；供批次编码一次性计算批次总长度。 */
    static long resultBodyLength(OrderResult result) {
        return RESULT_BODY_FIXED_LENGTH + (long) result.trades().size() * TRADE_FILL_LENGTH;
    }

    /** 结果帧（correlationId + 结果体）编码长度。 */
    static long resultFrameLength(OrderResult result) {
        return Long.BYTES + resultBodyLength(result);
    }

    /**
     * 把结果体直接写入大端缓冲区；供单条编码、结果帧与
     * {@link OrderResultBatchCodec#encodeResults(List)} 批次编码共用，保证线格式一致。
     */
    static void writeResult(ByteBuffer out, OrderResult result) {
        out.put((byte) (result.accepted() ? 1 : 0));
        out.put(result.reason());
        out.putLong(result.orderId());
        out.putLong(result.userId());
        out.putInt(result.symbolId());
        out.put(result.side());
        out.putLong(result.price());
        out.putLong(result.quantity());
        out.putLong(result.filledQuantity());
        out.putLong(result.remainingQuantity());
        out.put(result.status());
        List<TradeFill> trades = result.trades();
        out.putInt(trades.size());
        for (TradeFill trade : trades) {
            out.putLong(trade.tradeId());
            out.putInt(trade.symbolId());
            out.putLong(trade.price());
            out.putLong(trade.quantity());
            out.putLong(trade.takerOrderId());
            out.putLong(trade.makerOrderId());
            out.put(trade.takerSide());
        }
    }

    public static OrderRequest decodeSubmit(byte[] payload) {
        return read(payload, in -> {
            if (in.readByte() != TYPE_SUBMIT) {
                throw new IllegalArgumentException("not a submit request");
            }
            long orderId = in.readLong();
            long userId = in.readLong();
            int symbolId = in.readInt();
            byte side = in.readByte();
            byte orderType = in.readByte();
            long price = in.readLong();
            long quantity = in.readLong();
            String clientOrderId = in.readUTF();
            long timestamp = in.readLong();
            long amount = in.available() >= Long.BYTES ? in.readLong() : 0L;
            return new OrderRequest(
                    orderId, userId, symbolId, side, orderType,
                    price, quantity, clientOrderId, timestamp, amount);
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
            long userId = in.readLong();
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
                    accepted, reason, orderId, userId, symbolId, side, price, quantity,
                    filled, remaining, status, trades);
        });
    }

    /** Order Slot 结果流（{@code 1100 + slot}）上的一帧：correlationId + OrderResult。 */
    public record CorrelatedResult(long correlationId, OrderResult result) {
    }

    /**
     * 编码结果帧：Gateway 用它把异步结果与自己的请求配对（设计文档 §4/§5 的
     * “回执回到原 Order Slot”在 Gateway 侧的表现）。
     */
    public static byte[] encodeResultFrame(long correlationId, OrderResult result) {
        long length = resultFrameLength(result);
        if (length > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("order result frame too large: " + length);
        }
        byte[] frame = new byte[(int) length];
        ByteBuffer out = ByteBuffer.wrap(frame).order(ByteOrder.BIG_ENDIAN);
        out.putLong(correlationId);
        writeResult(out, result);
        return frame;
    }

    public static CorrelatedResult decodeResultFrame(byte[] payload) {
        if (payload == null || payload.length <= Long.BYTES) {
            throw new IllegalArgumentException("invalid order result frame length");
        }
        long correlationId = java.nio.ByteBuffer.wrap(payload, 0, Long.BYTES).getLong();
        byte[] body = java.util.Arrays.copyOfRange(payload, Long.BYTES, payload.length);
        return new CorrelatedResult(correlationId, decodeResult(body));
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
