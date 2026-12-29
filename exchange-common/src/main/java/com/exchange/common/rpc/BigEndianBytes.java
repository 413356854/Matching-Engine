package com.exchange.common.rpc;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/**
 * 直接按大端字节序读写 {@code byte[]} 的定长字段辅助方法。
 *
 * <p>热路径编解码避免 {@code ByteBuffer} 的 position 更新与边界检查开销；使用
 * {@link MethodHandles#byteArrayViewVarHandle} 的大端视图，C2 可内联为单次非对齐读写 +
 * 字节序转换（避免手写逐字节移位产生多次字节加载/存储），线格式与
 * {@code ByteOrder.BIG_ENDIAN} 完全一致。</p>
 */
final class BigEndianBytes {

    private static final VarHandle SHORT =
            MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.BIG_ENDIAN);
    private static final VarHandle INT =
            MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
    private static final VarHandle LONG =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

    private BigEndianBytes() {
    }

    static short getShort(byte[] source, int offset) {
        return (short) SHORT.get(source, offset);
    }

    static int getUnsignedShort(byte[] source, int offset) {
        return ((short) SHORT.get(source, offset)) & 0xFFFF;
    }

    static int getInt(byte[] source, int offset) {
        return (int) INT.get(source, offset);
    }

    static long getLong(byte[] source, int offset) {
        return (long) LONG.get(source, offset);
    }

    static void putShort(byte[] target, int offset, int value) {
        SHORT.set(target, offset, (short) value);
    }

    static void putInt(byte[] target, int offset, int value) {
        INT.set(target, offset, value);
    }

    static void putLong(byte[] target, int offset, long value) {
        LONG.set(target, offset, value);
    }
}
