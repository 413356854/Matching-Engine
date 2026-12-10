package com.me.order.recovery;

import org.springframework.stereotype.Component;

/**
 * 委托模块自己的 WAL 回放基线：快照 orderSeq。
 *
 * <p>{@link OrderSnapshotRecovery} 加载快照后写入；{@link OrderWalReplay} 从
 * {@code orderSeq + 1} 开始回放。没有快照（空状态启动）时保持 0，从第一条 WAL
 * 记录（opSeq 1）重建。
 */
@Component
public class OrderReplayBaseline {

    private volatile long orderSeq;

    /** 快照加载成功后调用。 */
    public void restore(long orderSeq) {
        if (orderSeq < 0) {
            throw new IllegalArgumentException(
                    "order replay baseline must not be negative: " + orderSeq);
        }
        this.orderSeq = orderSeq;
    }

    public long orderSeq() {
        return orderSeq;
    }
}
