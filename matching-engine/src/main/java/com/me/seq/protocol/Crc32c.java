package com.me.seq.protocol;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

public final class Crc32c {

    /** CRC 实例只保存计算状态，按线程复用，调用方之间不会嵌套。 */
    private static final ThreadLocal<CRC32C> CRC = ThreadLocal.withInitial(CRC32C::new);

    private Crc32c() {
    }

    public static int compute(byte[] data) {
        return compute(data, 0, data.length);
    }

    public static int compute(byte[] data, int offset, int length) {
        CRC32C crc = CRC.get();
        crc.reset();
        crc.update(data, offset, length);
        return (int) crc.getValue();
    }

    public static int compute(byte[] a, int aOffset, int aLength,
                              byte[] b, int bOffset, int bLength) {
        CRC32C crc = CRC.get();
        crc.reset();
        crc.update(a, aOffset, aLength);
        crc.update(b, bOffset, bLength);
        return (int) crc.getValue();
    }

    /**
     * 直接对 {@link ByteBuffer} 的两段区间计算 CRC，不复制到 byte[]。
     * offset 相对 buffer 的 index 0。
     */
    public static int compute(ByteBuffer data, int offset1, int length1,
                              int offset2, int length2) {
        CRC32C crc = CRC.get();
        crc.reset();
        ByteBuffer first = data.duplicate();
        first.position(offset1).limit(offset1 + length1);
        crc.update(first);
        ByteBuffer second = data.duplicate();
        second.position(offset2).limit(offset2 + length2);
        crc.update(second);
        return (int) crc.getValue();
    }
}
