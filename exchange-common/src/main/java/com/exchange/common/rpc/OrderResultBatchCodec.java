package com.exchange.common.rpc;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/**
 * Order Slot 结果流的批量信封：一次消息集执行期间产生的多个
 * {@link OrderRpcCodec#encodeResultFrame(long, com.exchange.common.api.OrderResult)} 帧
 * 按相关 id 顺序封装为一个 Aeron 消息，消息集结束后由 Order Slot 批量发送。
 *
 * <p>结果流本身按 Order Slot 分开（{@code 1100 + slot}），批次头只需记录帧数量和每帧长度，
 * 不重复携带 slot 或序列号。Gateway 仍必须通过 {@code FragmentAssembler} 重组可能被 Aeron
 * 拆分的批次消息，再用 {@link #decode(byte[])} 取回逐条结果帧。</p>
 *
 * <pre>
 * batch := magic:int("ORBT") | version:short(1) | count:int
 *          | count × (frameLength:int | OrderRpcCodec result frame)
 * </pre>
 */
public final class OrderResultBatchCodec {

    /** "ORBT" */
    public static final int MAGIC = 0x4F524254;
    /** 当前批量信封版本。 */
    public static final short VERSION = 1;
    /** 批量信封固定头长度：magic | version | count。 */
    public static final int HEADER_LENGTH = 4 + 2 + 4;
    /** 批次内单条结果帧的头长度。 */
    public static final int RECORD_HEADER_LENGTH = Integer.BYTES;

    private OrderResultBatchCodec() {
    }

    /**
     * 编码一个非空结果帧批次。
     *
     * @param frames 按产生顺序排列的 {@code OrderRpcCodec.encodeResultFrame} 结果，不能为空
     */
    public static byte[] encode(List<byte[]> frames) {
        if (frames == null || frames.isEmpty()) {
            throw new IllegalArgumentException("order result batch must not be empty");
        }
        long encodedBytes = HEADER_LENGTH;
        for (byte[] frame : frames) {
            if (frame == null) {
                throw new IllegalArgumentException("order result frame must not be null");
            }
            encodedBytes += RECORD_HEADER_LENGTH + frame.length;
        }
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("order result batch too large: " + encodedBytes);
        }
        byte[] bytes = new byte[(int) encodedBytes];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putInt(frames.size());
        for (byte[] frame : frames) {
            out.putInt(frame.length);
            out.put(frame);
        }
        return bytes;
    }

    /**
     * 直接把一组带 correlationId 的结果记录编码为批量信封，跳过逐条
     * {@link OrderRpcCodec#encodeResultFrame(long, com.exchange.common.api.OrderResult)}
     * 产生的中间 {@code byte[]}。每条记录的帧字节与单条编码完全一致，下游解码流程不变。
     *
     * @param results 按产生顺序排列的结果记录，不能为空且元素/结果不能为 null
     */
    public static byte[] encodeResults(List<OrderRpcCodec.CorrelatedResult> results) {
        if (results == null || results.isEmpty()) {
            throw new IllegalArgumentException("order result batch must not be empty");
        }
        int encodedBytes = encodedResultsLength(results, 0, results.size());
        byte[] bytes = new byte[encodedBytes];
        encodeResultsInto(results, 0, results.size(), bytes);
        return bytes;
    }

    /**
     * 计算 {@code results[from, to)} 编码后的信封长度（不含分配）。
     */
    public static int encodedResultsLength(
            List<OrderRpcCodec.CorrelatedResult> results, int from, int to) {
        if (results == null || from < 0 || to > results.size() || to - from <= 0) {
            throw new IllegalArgumentException("order result batch must not be empty");
        }
        long encodedBytes = HEADER_LENGTH;
        for (int i = from; i < to; i++) {
            OrderRpcCodec.CorrelatedResult record = results.get(i);
            if (record == null || record.result() == null) {
                throw new IllegalArgumentException("order result must not be null");
            }
            encodedBytes += RECORD_HEADER_LENGTH
                    + OrderRpcCodec.resultFrameLength(record.result());
        }
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("order result batch too large: " + encodedBytes);
        }
        return (int) encodedBytes;
    }

    /**
     * 直接把 {@code results[from, to)} 编码到调用方复用缓冲区（不产生中间数组、不做列表拷贝），
     * 字节与 {@link #encodeResults(List)} 完全一致；返回写入长度。
     */
    public static int encodeResultsInto(
            List<OrderRpcCodec.CorrelatedResult> results,
            int from,
            int to,
            byte[] target) {
        int length = encodedResultsLength(results, from, to);
        if (target == null || target.length < length) {
            throw new IllegalArgumentException(
                    "order result encode buffer too small: need=" + length
                            + " available=" + (target == null ? 0 : target.length));
        }
        ByteBuffer out = ByteBuffer.wrap(target, 0, length).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putInt(to - from);
        for (int i = from; i < to; i++) {
            OrderRpcCodec.CorrelatedResult record = results.get(i);
            long frameLength = OrderRpcCodec.resultFrameLength(record.result());
            out.putInt((int) frameLength);
            out.putLong(record.correlationId());
            OrderRpcCodec.writeResult(out, record.result());
        }
        return length;
    }

    /**
     * 解码一个结果批次，返回原始逐条结果帧（顺序与编码前一致）。
     * 每个帧可直接交给 {@link OrderRpcCodec#decodeResultFrame(byte[])}。
     */
    public static List<byte[]> decode(byte[] batch) {
        if (batch == null || batch.length < HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "order result batch too short: " + (batch == null ? 0 : batch.length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(batch).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            short version = in.getShort();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid order result batch magic: 0x" + Integer.toHexString(magic));
            }
            if (version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported order result batch version: " + version);
            }
            int count = in.getInt();
            if (count <= 0 || count > in.remaining() / RECORD_HEADER_LENGTH) {
                throw new IllegalArgumentException(
                        "invalid order result batch count: " + count);
            }
            List<byte[]> frames = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                if (in.remaining() < RECORD_HEADER_LENGTH) {
                    throw new IllegalArgumentException("order result batch frame header truncated");
                }
                int length = in.getInt();
                if (length < 0 || length > in.remaining()) {
                    throw new IllegalArgumentException(
                            "invalid order result frame length: " + length);
                }
                byte[] frame = new byte[length];
                in.get(frame);
                frames.add(frame);
            }
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(
                        "order result batch has trailing bytes: " + in.remaining());
            }
            return frames;
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("order result batch truncated", e);
        }
    }

    /** 是否为批量结果信封；仅检查固定魔数，版本错误在 {@link #decode(byte[])} 中明确报错。 */
    public static boolean isBatch(byte[] payload) {
        return payload != null
                && payload.length >= Integer.BYTES
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }
}
