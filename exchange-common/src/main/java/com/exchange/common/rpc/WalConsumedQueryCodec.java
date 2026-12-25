package com.exchange.common.rpc;

import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryRequest;
import com.exchange.common.api.WalConsumedQueryResult;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * WAL 重启申请/重启完成的 Aeron 请求/应答编解码（沿用原 consumed 查询协议，
 * 大端二进制，版本 1）。
 *
 * <p>这是独立于 Order 查询（1500/1501）和 WAL 输入/分发队列的控制旁路：请求携带
 * {@code model+slot}，应答按实际通道名称返回通道的已消费批次序列号。同一编解码同时
 * 用于申请与完成 Stream 对，操作类型由 WAL 侧服务实例决定。数据量为固定的几条通道，
 * 不承载批量 WAL 回放。</p>
 */
public final class WalConsumedQueryCodec {

    /** 请求魔数 "WCQR"。 */
    public static final int MAGIC_REQUEST = 0x57435152;
    /** 应答魔数 "WCQP"。 */
    public static final int MAGIC_RESPONSE = 0x57435150;
    public static final short VERSION = 1;

    /** 默认 WAL 重启申请请求流（原 consumed 查询流）；避免与 Order 查询 1500/1501 复用。 */
    public static final int DEFAULT_QUERY_STREAM = 1_510;
    /** 默认 WAL 重启申请应答流（原 consumed 查询应答流）。 */
    public static final int DEFAULT_REPLY_STREAM = 1_511;

    private static final int REQUEST_LENGTH =
            Integer.BYTES + Short.BYTES + Byte.BYTES + Long.BYTES + Integer.BYTES + Long.BYTES;
    private static final int RESPONSE_HEADER_LENGTH =
            Integer.BYTES + Short.BYTES + Long.BYTES + Byte.BYTES + Integer.BYTES + Integer.BYTES;
    private static final int MAX_CHANNELS = 32;
    private static final int MAX_NAME_BYTES = 64;

    private WalConsumedQueryCodec() {
    }

    /** 解码后的重启控制请求。 */
    public record Request(long correlationId, WalConsumedQueryRequest query) {
    }

    /** 解码后的重启控制应答（携带 consumed 快照）。 */
    public record Response(long correlationId, WalConsumedQueryResult result) {
    }

    public static byte[] encodeRequest(
            long correlationId, WalConsumedModel model, int slot) {
        return encodeRequest(correlationId, new WalConsumedQueryRequest(model, slot));
    }

    public static byte[] encodeRequest(long correlationId, WalConsumedQueryRequest query) {
        if (query == null) {
            throw new IllegalArgumentException("query must not be null");
        }
        ByteBuffer buffer = ByteBuffer.allocate(REQUEST_LENGTH).order(ByteOrder.BIG_ENDIAN);
        buffer.putInt(MAGIC_REQUEST);
        buffer.putShort(VERSION);
        buffer.put(query.model().code());
        buffer.putLong(correlationId);
        buffer.putInt(query.slot());
        buffer.putLong(System.currentTimeMillis());
        return buffer.array();
    }

    public static Request decodeRequest(byte[] payload) {
        requireLength(payload, REQUEST_LENGTH, "WAL consumed query request");
        ByteBuffer buffer = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
        int magic = buffer.getInt();
        if (magic != MAGIC_REQUEST) {
            throw new IllegalArgumentException("bad WAL consumed query request magic: " + magic);
        }
        short version = buffer.getShort();
        if (version != VERSION) {
            throw new IllegalArgumentException(
                    "unsupported WAL consumed query version: " + version);
        }
        WalConsumedModel model = WalConsumedModel.of(buffer.get());
        long correlationId = buffer.getLong();
        int slot = buffer.getInt();
        buffer.getLong(); // timestamp
        return new Request(correlationId, new WalConsumedQueryRequest(model, slot));
    }

    public static byte[] encodeResponse(long correlationId, WalConsumedQueryResult result) {
        if (result == null) {
            throw new IllegalArgumentException("result must not be null");
        }
        Map<String, Long> sequences = result.sequences();
        if (sequences.size() > MAX_CHANNELS) {
            throw new IllegalArgumentException(
                    "too many WAL consumed sequence channels: " + sequences.size());
        }
        int length = RESPONSE_HEADER_LENGTH;
        for (String name : sequences.keySet()) {
            length += Short.BYTES + utf8(name).length + Long.BYTES;
        }
        ByteBuffer buffer = ByteBuffer.allocate(length).order(ByteOrder.BIG_ENDIAN);
        buffer.putInt(MAGIC_RESPONSE);
        buffer.putShort(VERSION);
        buffer.putLong(correlationId);
        buffer.put(result.model().code());
        buffer.putInt(result.slot());
        buffer.putInt(sequences.size());
        for (Map.Entry<String, Long> entry : sequences.entrySet()) {
            byte[] name = utf8(entry.getKey());
            if (name.length == 0 || name.length > MAX_NAME_BYTES) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed sequence channel name length: " + name.length);
            }
            buffer.putShort((short) name.length);
            buffer.put(name);
            buffer.putLong(entry.getValue());
        }
        return buffer.array();
    }

    public static Response decodeResponse(byte[] payload) {
        requireLength(payload, RESPONSE_HEADER_LENGTH, "WAL consumed query response");
        ByteBuffer buffer = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
        int magic = buffer.getInt();
        if (magic != MAGIC_RESPONSE) {
            throw new IllegalArgumentException("bad WAL consumed query response magic: " + magic);
        }
        short version = buffer.getShort();
        if (version != VERSION) {
            throw new IllegalArgumentException(
                    "unsupported WAL consumed query version: " + version);
        }
        long correlationId = buffer.getLong();
        WalConsumedModel model = WalConsumedModel.of(buffer.get());
        int slot = buffer.getInt();
        int count = buffer.getInt();
        if (count < 0 || count > MAX_CHANNELS) {
            throw new IllegalArgumentException(
                    "invalid WAL consumed sequence channel count: " + count);
        }
        LinkedHashMap<String, Long> sequences = new LinkedHashMap<>(count);
        for (int i = 0; i < count; i++) {
            requireRemaining(buffer, Short.BYTES, "truncated WAL consumed channel name length");
            int nameLength = Short.toUnsignedInt(buffer.getShort());
            if (nameLength == 0 || nameLength > MAX_NAME_BYTES) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed sequence channel name length: " + nameLength);
            }
            requireRemaining(buffer, nameLength, "truncated WAL consumed channel name");
            byte[] nameBytes = new byte[nameLength];
            buffer.get(nameBytes);
            String name = new String(nameBytes, StandardCharsets.UTF_8);
            if (name.isBlank()) {
                throw new IllegalArgumentException(
                        "WAL consumed sequence channel name must not be blank");
            }
            requireRemaining(buffer, Long.BYTES, "truncated WAL consumed sequence value");
            long sequence = buffer.getLong();
            if (sequence < 0L) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed sequence: " + name + "=" + sequence);
            }
            if (sequences.put(name, sequence) != null) {
                throw new IllegalArgumentException(
                        "duplicate WAL consumed sequence channel: " + name);
            }
        }
        return new Response(
                correlationId, new WalConsumedQueryResult(model, slot, sequences));
    }

    private static byte[] utf8(String value) {
        if (value == null) {
            throw new IllegalArgumentException("channel name must not be null");
        }
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static void requireLength(byte[] payload, int expected, String description) {
        if (payload == null || payload.length < expected) {
            throw new IllegalArgumentException(description + " too short");
        }
    }

    private static void requireRemaining(ByteBuffer buffer, int bytes, String message) {
        if (buffer.remaining() < bytes) {
            throw new IllegalArgumentException(message);
        }
    }
}
