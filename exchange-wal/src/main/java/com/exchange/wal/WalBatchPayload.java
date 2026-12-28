package com.exchange.wal;

import com.exchange.common.rpc.AccountCommandBatchCodec;
import java.util.Arrays;

/**
 * Account WAL 消费热路径的批级连续缓冲：按命令顺序把原始命令字节追加到同一块 {@code data}
 * 中，用 {@code offsets} 记录每条命令的起止位置，避免逐条 {@code new byte[length]} 以及
 * {@code List<byte[]>} 的数组/列表拷贝。
 *
 * <p>本类在消费线程中累积命令；批次提交时 {@link #prepareHandoff()} 标记为两个引用
 * （WAL Slot writer 落盘 + 同轮下游 {@link com.exchange.wal.aeron.WalService} 分发），
 * 两方各自读取完成后调用 {@link #release()}；引用归零时缓冲归还
 * {@link WalBatchPayloadPool} 复用。提交后数据只读，多线程同时读取安全。</p>
 *
 * <p>非线程安全累积阶段由单个 Account WAL 消费线程独占；{@link #release()} 通过实例锁保证
 * 两个引用方跨线程释放的可见性与计数正确。</p>
 */
public final class WalBatchPayload {

    /** 初始连续数据容量：容纳一整批 1000 条最大固定长度 Account 命令的原始字节。 */
    public static final int INITIAL_DATA_CAPACITY = AccountCommandBatchCodec.MAX_ENVELOPE_LENGTH;
    /** 初始偏移数组容量：{@code MAX_RECORDS + 1} 个边界（offsets[0] = 0）。 */
    public static final int INITIAL_RECORD_CAPACITY = AccountCommandBatchCodec.MAX_RECORDS + 1;

    private final WalBatchPayloadPool pool;
    private byte[] data;
    /** offsets[i] 为第 i 条命令起始位置，offsets[i + 1] 为结束位置；offsets[0] = 0。 */
    private int[] offsets;
    private int count;
    private int dataLength;
    private int references;

    WalBatchPayload(WalBatchPayloadPool pool) {
        this.pool = pool;
        this.data = new byte[INITIAL_DATA_CAPACITY];
        this.offsets = new int[INITIAL_RECORD_CAPACITY];
    }

    /** 追加一条命令字节到批次缓冲末尾（拷贝一次到连续缓冲，不保留调用方数组引用）。 */
    public void append(byte[] source, int offset, int length) {
        if (source == null) {
            throw new IllegalArgumentException("command source must not be null");
        }
        if (offset < 0 || length < 0 || offset > source.length - length) {
            throw new IllegalArgumentException(
                    "invalid command slice: offset=" + offset + " length=" + length
                            + " sourceLength=" + source.length);
        }
        int neededCount = count + 1;
        int neededBytes = dataLength + length;
        if (neededCount >= offsets.length) {
            offsets = Arrays.copyOf(offsets,
                    Math.max(neededCount + 1, offsets.length * 2));
        }
        if (neededBytes > data.length) {
            data = Arrays.copyOf(data, Math.max(neededBytes, data.length * 2));
        }
        System.arraycopy(source, offset, data, dataLength, length);
        dataLength = neededBytes;
        count = neededCount;
        offsets[count] = dataLength;
    }

    /** 提交前封存：置为两个读取引用（WAL writer 与下游分发各释放一次）。 */
    public synchronized void prepareHandoff() {
        if (references != 0) {
            throw new IllegalStateException("payload already handed off: references=" + references);
        }
        if (count <= 0) {
            throw new IllegalStateException("cannot hand off empty batch payload");
        }
        references = 2;
    }

    /**
     * 释放一个读取引用；归零时把本对象归还缓冲池复用。每个读取方（writer/分发）必须恰好
     * 调用一次。
     */
    public void release() {
        boolean returnToPool;
        synchronized (this) {
            if (references <= 0) {
                throw new IllegalStateException(
                        "payload released more times than owned: references=" + references);
            }
            returnToPool = --references == 0;
        }
        if (returnToPool) {
            pool.release(this);
        }
    }

    /** 归还池后的累积前重置（由池在独占持有时调用）。 */
    void resetForAccumulation() {
        count = 0;
        dataLength = 0;
        references = 0;
        offsets[0] = 0;
    }

    /** 连续命令字节缓冲区（仅 {@code [0, dataLength)} 有效）。 */
    public byte[] data() {
        return data;
    }

    /** 命令切片边界数组：第 i 条命令位于 {@code [offsets[i], offsets[i+1])}。 */
    public int[] offsets() {
        return offsets;
    }

    public int count() {
        return count;
    }

    public int dataLength() {
        return dataLength;
    }
}
