package com.exchange.wal.consumed;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 按 Account Slot 独立维护的业务 applied 水位。
 *
 * <p>每个 Account Slot 完成自己的入站批次后，通过 FARC 带回本 Slot 的 account applied
 * sequence 以及每个 Order Slot 的 insert/update 来源 applied sequence。这里按
 * {@code [accountSlot][orderSlot]} 分开保存；Order 重启查询时跨 Account Slot 取最大值。
 * 原先由共享 WAL account consumer 根据 FBRC/SBRC 维护的全局 Order applied 已删除。</p>
 */
public final class WalAppliedWatermarks {

    private final int orderSlots;
    private final int accountSlots;
    private final AtomicLong[] accountApplied;
    private final AtomicLong[][] orderInsertApplied;
    private final AtomicLong[][] orderUpdateApplied;

    public WalAppliedWatermarks(int orderSlots, int accountSlots) {
        if (orderSlots < 0 || accountSlots < 0) {
            throw new IllegalArgumentException(
                    "slot counts must be >= 0: order=" + orderSlots
                            + " account=" + accountSlots);
        }
        this.orderSlots = orderSlots;
        this.accountSlots = accountSlots;
        this.accountApplied = new AtomicLong[accountSlots];
        this.orderInsertApplied = new AtomicLong[accountSlots][orderSlots];
        this.orderUpdateApplied = new AtomicLong[accountSlots][orderSlots];
        for (int accountSlot = 0; accountSlot < accountSlots; accountSlot++) {
            accountApplied[accountSlot] = new AtomicLong();
            for (int orderSlot = 0; orderSlot < orderSlots; orderSlot++) {
                orderInsertApplied[accountSlot][orderSlot] = new AtomicLong();
                orderUpdateApplied[accountSlot][orderSlot] = new AtomicLong();
            }
        }
    }

    /** 合并一个 Account Slot 自己上报的 FARC applied 快照，所有值只增不减。 */
    public void recordFarc(
            int accountSlot,
            long accountAppliedSeq,
            List<WalOrderAppliedProgress> orderApplied) {
        if (accountSlot < 0 || accountSlot >= accountSlots) {
            return;
        }
        accountApplied[accountSlot].accumulateAndGet(accountAppliedSeq, Math::max);
        if (orderApplied == null) {
            return;
        }
        for (WalOrderAppliedProgress progress : orderApplied) {
            if (progress == null
                    || progress.orderSlot() < 0 || progress.orderSlot() >= orderSlots) {
                continue;
            }
            orderInsertApplied[accountSlot][progress.orderSlot()].accumulateAndGet(
                    progress.orderInsertAppliedSeq(), Math::max);
            orderUpdateApplied[accountSlot][progress.orderSlot()].accumulateAndGet(
                    progress.orderUpdateAppliedSeq(), Math::max);
        }
    }

    /** 合并一个持久化快照（只取最大值）。 */
    public void restore(int accountSlot, WalAccountAppliedSnapshot snapshot) {
        if (snapshot != null) {
            recordFarc(accountSlot, snapshot.accountAppliedSeq(), snapshot.orderApplied());
        }
    }

    public long accountApplied(int accountSlot) {
        return accountApplied[accountSlot].get();
    }

    /** Order Slots 重启时跨 Account Slot 取最大值。 */
    public long maxOrderInsertApplied(int orderSlot) {
        long max = 0L;
        for (int accountSlot = 0; accountSlot < accountSlots; accountSlot++) {
            max = Math.max(max, orderInsertApplied[accountSlot][orderSlot].get());
        }
        return max;
    }

    public long maxOrderUpdateApplied(int orderSlot) {
        long max = 0L;
        for (int accountSlot = 0; accountSlot < accountSlots; accountSlot++) {
            max = Math.max(max, orderUpdateApplied[accountSlot][orderSlot].get());
        }
        return max;
    }

    /** 取得某个 Account Slot 自己的完整 applied 快照，写入其 .consumed WCCP 检查点。 */
    public WalAccountAppliedSnapshot snapshot(int accountSlot) {
        List<WalOrderAppliedProgress> order = new ArrayList<>(orderSlots);
        for (int orderSlot = 0; orderSlot < orderSlots; orderSlot++) {
            order.add(new WalOrderAppliedProgress(
                    orderSlot,
                    orderInsertApplied[accountSlot][orderSlot].get(),
                    orderUpdateApplied[accountSlot][orderSlot].get()));
        }
        return new WalAccountAppliedSnapshot(accountApplied[accountSlot].get(), order);
    }
}
