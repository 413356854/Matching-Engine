package com.me.account.apply;

import com.me.account.sharding.AccountSharding;
import com.me.kafka.BatchOutput;

/**
 * 一个正在并行 apply 的账户批次：opSeq、8 个 slot 的命令下标、结果槽位与完成计数。
 *
 * <p>poller 在 {@code accountLock} 内创建并发布；8 个 slot handler 按各自的下标数组
 * 顺序 apply，把结果写回子类的结果数组（互不重叠的 index），然后调用
 * {@link #completeSlot(int)}。第 8 个完成的 handler 触发聚合回调。
 *
 * <p>结果数组按“原命令 index”写，聚合时按 0..n-1 顺序读取，因此与完成顺序无关。
 */
public abstract class AccountBatchContext {

    /**
     * 输入帧的链路序号（对标序列号）：freeze 取 2002 的 {@code batch.linkSeq()}，
     * settle 取 2004 的 {@code batch.linkSeq()}。epilogue 用它和发送侧
     * {@code sendFreezeAckSeq/sendSettleAckSeq + 1} 对齐，决定下一个要发出的批次。
     */
    private final long linkSeq;
    private final long opSeq;
    private final BatchOutput output;
    private final int[][] indexes;
    private final Object lock = new Object();
    private int remaining = AccountSharding.SLOTS;
    private volatile boolean complete;
    private volatile Throwable failure;

    protected AccountBatchContext(long linkSeq, long opSeq,
                                  BatchOutput output, int[][] indexes) {
        if (indexes == null || indexes.length != AccountSharding.SLOTS) {
            throw new IllegalArgumentException("indexes must have " + AccountSharding.SLOTS
                    + " slots");
        }
        this.linkSeq = linkSeq;
        this.opSeq = opSeq;
        this.output = output;
        this.indexes = indexes;
    }

    /** 输入链路的对标序列号；epilogue 按 sendAckSeq + 1 匹配它。 */
    public final long linkSeq() {
        return linkSeq;
    }

    /** 业务主序列号（写入 seq-info / WAL），可能被充值等路径占用而跳号。 */
    public final long opSeq() {
        return opSeq;
    }

    public final BatchOutput output() {
        return output;
    }

    public final int[] indexes(int slot) {
        return indexes[slot];
    }

    /** 本批命令数（含 null / 非本链路命令，与原串行循环口径一致）。 */
    public abstract int commandCount();

    /** 尚未完成 completeSlot 的 slot 数；用于卡住时的诊断日志。 */
    public final int remainingSlots() {
        synchronized (lock) {
            return remaining;
        }
    }

    /** 任一线程失败后调用；只保留第一个异常。 */
    public final void fail(Throwable error) {
        if (error == null) {
            return;
        }
        synchronized (lock) {
            if (failure == null) {
                failure = error;
            }
        }
    }

    public final Throwable failure() {
        return failure;
    }

    /**
     * 一个 slot 完成（正常或空包）。结果数组已由该 slot 写入。
     *
     * @return true 表示这是第 8 个完成的 slot，调用方应执行聚合
     */
    public final boolean completeSlot(int slot) {
        synchronized (lock) {
            if (remaining <= 0) {
                throw new IllegalStateException("account batch completed more than "
                        + AccountSharding.SLOTS + " slots: opSeq=" + opSeq);
            }
            if (--remaining == 0) {
                complete = true;
                return true;
            }
            return false;
        }
    }

    /** 8 个 slot 是否已全部完成；epilogue 线程据此聚合/发出。 */
    public final boolean isComplete() {
        return complete;
    }

}
