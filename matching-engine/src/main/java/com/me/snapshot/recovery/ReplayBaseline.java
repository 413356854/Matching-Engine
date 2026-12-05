package com.me.snapshot.recovery;

import org.springframework.stereotype.Component;

/**
 * 快照切点与序列号 WAL 回放的衔接水位。
 *
 * <p>快照恢复（phase 10）在加载快照并把内存 / 序列号恢复到切点后写入这里；
 * 序列号 WAL 回放（phase 70）从这里读取各模块的起始 opSeq：
 * {@code accountSeq + 1} / {@code orderSeq + 1}。
 *
 * <p>没有快照（恢复关闭或允许空启动且找不到快照）时保持 0，表示 WAL 从 0 开始重建；
 * 只有明确加载了快照才会写入非零水位，避免把“快照已覆盖的前缀”再重放一遍。
 */
@Component
public class ReplayBaseline {

    private volatile long accountSeq;
    private volatile long orderSeq;
    private volatile long backupId;

    /** 快照加载成功后调用；同一进程只调用一次。 */
    public void restore(long accountSeq, long orderSeq, long backupId) {
        if (accountSeq < 0 || orderSeq < 0) {
            throw new IllegalArgumentException("replay baseline must not be negative: account="
                    + accountSeq + ", order=" + orderSeq);
        }
        this.accountSeq = accountSeq;
        this.orderSeq = orderSeq;
        this.backupId = backupId;
    }

    public long accountSeq() {
        return accountSeq;
    }

    public long orderSeq() {
        return orderSeq;
    }

    public long backupId() {
        return backupId;
    }
}
