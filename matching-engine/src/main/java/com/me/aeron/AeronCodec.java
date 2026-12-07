package com.me.aeron;

import com.me.account.dto.AeronDepositCommandsBatch;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.seq.protocol.SeqProtocol;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import com.me.shared.gateway.AeronOrderAck;
import com.me.shared.gateway.AeronOrderRequest;
import java.nio.ByteOrder;
import java.util.Arrays;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.apache.fory.Fory;
import org.apache.fory.memory.MemoryBuffer;
import org.springframework.stereotype.Component;

/**
 * Aeron 消息编解码：4 字节大端长度前缀 + Fory 负载。
 *
 * <p>发布线程和消费线程各自持有独立的 {@link Fory}（{@link ThreadLocal}），因为 Fory
 * 实例不是线程安全的。消息长度同时受 {@code app.aeron.max-message-bytes} 限制，解码时
 * 会校验前缀长度与实际 fragment 长度一致，避免损坏消息导致越界读取。
 */
@Component
public class AeronCodec {

    private static final int INITIAL_BUFFER_BYTES = 64 * 1024;

    private final ThreadLocal<Fory> fory = ThreadLocal.withInitial(AeronFory::newFory);
    private final ThreadLocal<MemoryBuffer> serializeBuffer =
            ThreadLocal.withInitial(() -> MemoryBuffer.newHeapBuffer(INITIAL_BUFFER_BYTES));
    private final ThreadLocal<byte[]> readBuffer =
            ThreadLocal.withInitial(() -> new byte[INITIAL_BUFFER_BYTES]);
    private final ThreadLocal<byte[]> walBuffer =
            ThreadLocal.withInitial(() -> new byte[INITIAL_BUFFER_BYTES]);
    private final int maxMessageBytes;

    public AeronCodec(AeronProperties properties) {
        this.maxMessageBytes = properties.maxMessageBytes();
    }

    /** 编码下单/撤单请求，返回写入的字节数。 */
    public int encodeRequest(AeronOrderRequest request, MutableDirectBuffer buffer, int offset) {
        return encode(request, buffer, offset);
    }

    /** 解码下单/撤单请求；长度或格式非法时抛出 {@link IllegalArgumentException}。 */
    public AeronOrderRequest decodeRequest(DirectBuffer buffer, int offset, int length) {
        return decode(buffer, offset, length, AeronOrderRequest.class);
    }

    /** 编码 ingress ack，返回写入的字节数。 */
    public int encodeAck(AeronOrderAck ack, MutableDirectBuffer buffer, int offset) {
        return encode(ack, buffer, offset);
    }

    /** 解码 ingress ack；长度或格式非法时抛出 {@link IllegalArgumentException}。 */
    public AeronOrderAck decodeAck(DirectBuffer buffer, int offset, int length) {
        return decode(buffer, offset, length, AeronOrderAck.class);
    }

    /** 冻结账单负载：Fory 编码，上限 1MiB（SeqProtocol.MAX_PAYLOAD_BYTES）。 */
    public byte[] encodeFreezeBatch(AeronFreezeCommandsBatch batch) {
        return serialize(batch, SeqProtocol.MAX_PAYLOAD_BYTES);
    }

    /** 解码冻结账单负载。 */
    public AeronFreezeCommandsBatch decodeFreezeBatch(byte[] payload) {
        if (payload == null || payload.length == 0
                || payload.length > SeqProtocol.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("freeze batch payload length invalid: "
                    + (payload == null ? 0 : payload.length));
        }
        return deserialize(payload, AeronFreezeCommandsBatch.class);
    }

    /** 从 Aeron fragment 解码冻结账单（4 字节长度前缀 + Fory 负载）。 */
    public AeronFreezeCommandsBatch decodeFreezeBatch(DirectBuffer buffer, int offset, int length) {
        return decode(buffer, offset, length, SeqProtocol.MAX_PAYLOAD_BYTES,
                AeronFreezeCommandsBatch.class);
    }

    /** 冻结回执负载：Fory 编码，上限 1MiB。 */
    public byte[] encodeFreezeResultBatch(AeronFreezeResultBatch batch) {
        return serialize(batch, SeqProtocol.MAX_PAYLOAD_BYTES);
    }

    /** 解码冻结回执负载。 */
    public AeronFreezeResultBatch decodeFreezeResultBatch(byte[] payload) {
        if (payload == null || payload.length == 0
                || payload.length > SeqProtocol.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("freeze result payload length invalid: "
                    + (payload == null ? 0 : payload.length));
        }
        return deserialize(payload, AeronFreezeResultBatch.class);
    }

    /** 从 Aeron fragment 解码冻结回执（4 字节长度前缀 + Fory 负载）。 */
    public AeronFreezeResultBatch decodeFreezeResultBatch(DirectBuffer buffer, int offset,
                                                          int length) {
        return decode(buffer, offset, length, SeqProtocol.MAX_PAYLOAD_BYTES,
                AeronFreezeResultBatch.class);
    }

    /** 清算账单负载：Fory 编码，上限 1MiB。 */
    public byte[] encodeSettlementBatch(AeronSettlementBatch batch) {
        return serialize(batch, SeqProtocol.MAX_PAYLOAD_BYTES);
    }

    /** 解码清算账单负载。 */
    public AeronSettlementBatch decodeSettlementBatch(byte[] payload) {
        if (payload == null || payload.length == 0
                || payload.length > SeqProtocol.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("settlement payload length invalid: "
                    + (payload == null ? 0 : payload.length));
        }
        return deserialize(payload, AeronSettlementBatch.class);
    }

    /** 从 Aeron fragment 解码清算账单（4 字节长度前缀 + Fory 负载）。 */
    public AeronSettlementBatch decodeSettlementBatch(DirectBuffer buffer, int offset,
                                                      int length) {
        return decode(buffer, offset, length, SeqProtocol.MAX_PAYLOAD_BYTES,
                AeronSettlementBatch.class);
    }

    /** 充值 / 提现命令负载：Fory 编码，上限 1MiB。 */
    public byte[] encodeDepositBatch(AeronDepositCommandsBatch batch) {
        return serialize(batch, SeqProtocol.MAX_PAYLOAD_BYTES);
    }

    /** 解码充值 / 提现命令负载。 */
    public AeronDepositCommandsBatch decodeDepositBatch(byte[] payload) {
        if (payload == null || payload.length == 0
                || payload.length > SeqProtocol.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("deposit batch payload length invalid: "
                    + (payload == null ? 0 : payload.length));
        }
        return deserialize(payload, AeronDepositCommandsBatch.class);
    }

    /** 从 Aeron fragment 解码充值 / 提现命令（4 字节长度前缀 + Fory 负载）。 */
    public AeronDepositCommandsBatch decodeDepositBatch(DirectBuffer buffer, int offset,
                                                        int length) {
        return decode(buffer, offset, length, SeqProtocol.MAX_PAYLOAD_BYTES,
                AeronDepositCommandsBatch.class);
    }

    /**
     * 编码一条 WAL 记录（委托 → 序列号模块）；序列号模块只按字节持久化。长度上限 1MiB。
     */
    public int encodeWalRecord(WalRecord record, MutableDirectBuffer buffer, int offset) {
        int recordLength = WalRecordCodec.encodedLength(record);
        if (recordLength > SeqProtocol.MAX_RECORD_BYTES) {
            throw new IllegalArgumentException("WAL record exceeds max size: " + recordLength
                    + " > " + SeqProtocol.MAX_RECORD_BYTES);
        }
        byte[] out = walBuffer.get();
        if (out.length < recordLength) {
            out = new byte[Math.max(recordLength, out.length * 2)];
            walBuffer.set(out);
        }
        WalRecordCodec.encode(record, out, 0);
        buffer.putInt(offset, recordLength, ByteOrder.BIG_ENDIAN);
        buffer.putBytes(offset + Integer.BYTES, out, 0, recordLength);
        return Integer.BYTES + recordLength;
    }

    /** 解码一条 WAL 记录；长度或格式非法时抛出 {@link IllegalArgumentException}。 */
    public WalRecord decodeWalRecord(DirectBuffer buffer, int offset, int length) {
        int payloadLength = payloadLength(buffer, offset, length, SeqProtocol.MAX_RECORD_BYTES);
        byte[] payload = ensureReadBuffer(payloadLength);
        buffer.getBytes(offset + Integer.BYTES, payload, 0, payloadLength);
        return WalRecordCodec.decode(payload, payloadLength);
    }

    private int encode(Object value, MutableDirectBuffer target, int offset) {
        MemoryBuffer payloadBuffer = serializeBuffer.get();
        payloadBuffer.writerIndex(0);
        fory.get().serialize(payloadBuffer, value);
        int length = payloadBuffer.writerIndex();
        if (length > maxMessageBytes) {
            throw new IllegalArgumentException(
                    "aeron message exceeds max size: " + length + " > " + maxMessageBytes);
        }
        target.putInt(offset, length, ByteOrder.BIG_ENDIAN);
        target.putBytes(offset + Integer.BYTES, payloadBuffer.getHeapMemory(), 0, length);
        return Integer.BYTES + length;
    }

    private byte[] serialize(Object value, int maxBytes) {
        MemoryBuffer payloadBuffer = serializeBuffer.get();
        payloadBuffer.writerIndex(0);
        fory.get().serialize(payloadBuffer, value);
        int length = payloadBuffer.writerIndex();
        if (length > maxBytes) {
            throw new IllegalArgumentException(
                    "aeron message exceeds max size: " + length + " > " + maxBytes);
        }
        return Arrays.copyOf(payloadBuffer.getHeapMemory(), length);
    }

    private <T> T deserialize(byte[] payload, Class<T> type) {
        return fory.get().deserialize(payload, type);
    }

    private static int payloadLength(DirectBuffer buffer, int offset, int length, int maxBytes) {
        if (length < Integer.BYTES) {
            throw new IllegalArgumentException("aeron message too short: " + length);
        }
        int payloadLength = buffer.getInt(offset, ByteOrder.BIG_ENDIAN);
        if (payloadLength <= 0 || payloadLength > maxBytes) {
            throw new IllegalArgumentException("aeron payload length invalid: " + payloadLength);
        }
        if (payloadLength != length - Integer.BYTES) {
            throw new IllegalArgumentException("aeron payload length mismatch: prefix="
                    + payloadLength + ", fragment=" + length);
        }
        return payloadLength;
    }

    private byte[] ensureReadBuffer(int length) {
        byte[] payload = readBuffer.get();
        if (payload.length < length) {
            payload = new byte[Math.max(length, payload.length * 2)];
            readBuffer.set(payload);
        }
        return payload;
    }

    private <T> T decode(DirectBuffer buffer, int offset, int length, Class<T> type) {
        return decode(buffer, offset, length, maxMessageBytes, type);
    }

    private <T> T decode(DirectBuffer buffer, int offset, int length, int maxBytes,
                         Class<T> type) {
        int payloadLength = payloadLength(buffer, offset, length, maxBytes);
        byte[] payload = ensureReadBuffer(payloadLength);
        buffer.getBytes(offset + Integer.BYTES, payload, 0, payloadLength);
        return fory.get().deserialize(MemoryBuffer.fromByteArray(payload), type);
    }
}
