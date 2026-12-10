package com.me.account.recovery;

import org.springframework.stereotype.Component;

/**
 * 账户模块自己的 WAL 回放基线：快照 accountSeq。
 *
 * <p>{@link AccountSnapshotRecovery} 加载快照后写入；{@link AccountWalReplay} 从
 * {@code accountSeq + 1} 开始回放。没有快照（空状态启动）时保持 0，从第一条 WAL
 * 记录（opSeq 1）重建。
 */
@Component
public class AccountReplayBaseline {

    private volatile long accountSeq;

    /** 快照加载成功后调用。 */
    public void restore(long accountSeq) {
        if (accountSeq < 0) {
            throw new IllegalArgumentException(
                    "account replay baseline must not be negative: " + accountSeq);
        }
        this.accountSeq = accountSeq;
    }

    public long accountSeq() {
        return accountSeq;
    }
}
