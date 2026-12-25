package com.exchange.wal.consumed;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 一个 Account Slot 自己维护的独立 applied 快照：本 Slot 的 Account 批次 applied sequence，
 * 以及它对每个 Order Slot 的 insert/update 来源 lane applied sequence。
 */
public record WalAccountAppliedSnapshot(
        long accountAppliedSeq, List<WalOrderAppliedProgress> orderApplied) {

    public static final WalAccountAppliedSnapshot EMPTY =
            new WalAccountAppliedSnapshot(0L, List.of());

    public WalAccountAppliedSnapshot {
        if (accountAppliedSeq < 0L) {
            throw new IllegalArgumentException(
                    "accountAppliedSeq must be >= 0: " + accountAppliedSeq);
        }
        if (orderApplied == null) {
            throw new IllegalArgumentException("orderApplied must not be null");
        }
        orderApplied = List.copyOf(orderApplied);
        Set<Integer> seen = new HashSet<>();
        for (WalOrderAppliedProgress progress : orderApplied) {
            if (progress == null) {
                throw new IllegalArgumentException("orderApplied must not contain null");
            }
            if (!seen.add(progress.orderSlot())) {
                throw new IllegalArgumentException(
                        "duplicate order applied slot: " + progress.orderSlot());
            }
        }
    }

    /** 只读查询某个 Order Slot 的 insert/update applied；缺失返回 0。 */
    public long orderInsertAppliedSeq(int orderSlot) {
        for (WalOrderAppliedProgress progress : orderApplied) {
            if (progress.orderSlot() == orderSlot) {
                return progress.orderInsertAppliedSeq();
            }
        }
        return 0L;
    }

    public long orderUpdateAppliedSeq(int orderSlot) {
        for (WalOrderAppliedProgress progress : orderApplied) {
            if (progress.orderSlot() == orderSlot) {
                return progress.orderUpdateAppliedSeq();
            }
        }
        return 0L;
    }
}
