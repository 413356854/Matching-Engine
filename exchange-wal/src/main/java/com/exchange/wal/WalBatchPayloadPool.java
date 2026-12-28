package com.exchange.wal;

import java.util.ArrayDeque;

/**
 * {@link WalBatchPayload} 复用池（线程安全）。Account WAL 消费线程从池中取空缓冲累积命令，
 * 批次提交后由 WAL writer 与下游分发各自释放引用，引用归零时缓冲回到池中复用；仅当池空
 * （背压期间同时在途批次数增长）时才分配新缓冲。
 */
public final class WalBatchPayloadPool {

    private final ArrayDeque<WalBatchPayload> free = new ArrayDeque<>();

    /** 取一个空的批次缓冲（池空时新建）。 */
    public WalBatchPayload acquireEmpty() {
        WalBatchPayload payload;
        synchronized (this) {
            payload = free.pollFirst();
        }
        if (payload == null) {
            return new WalBatchPayload(this);
        }
        payload.resetForAccumulation();
        return payload;
    }

    /** 归还一个引用已归零的批次缓冲。 */
    void release(WalBatchPayload payload) {
        synchronized (this) {
            free.addLast(payload);
        }
    }

    /** 当前池中可复用缓冲数（观测/测试用）。 */
    public int pooledCount() {
        synchronized (this) {
            return free.size();
        }
    }
}
