package com.me.seq.protocol;

import java.util.zip.CRC32C;

public final class Crc32c {

    private Crc32c() {
    }

    public static int compute(byte[] data) {
        return compute(data, 0, data.length);
    }

    public static int compute(byte[] data, int offset, int length) {
        CRC32C crc = new CRC32C();
        crc.update(data, offset, length);
        return (int) crc.getValue();
    }

    public static int compute(byte[] a, int aOffset, int aLength,
                              byte[] b, int bOffset, int bLength) {
        CRC32C crc = new CRC32C();
        crc.update(a, aOffset, aLength);
        crc.update(b, bOffset, bLength);
        return (int) crc.getValue();
    }
}
