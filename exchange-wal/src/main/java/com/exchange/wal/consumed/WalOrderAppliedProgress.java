package com.exchange.wal.consumed;

/**
 * 一个 Account Slot 对某个 Order Slot 两条来源 lane（ORDER_INSERT / ORDER_UPDATE）
 * 已应用到的最高来源批次 sequence。该值来自 Account Slot 处理完本槽入站批次后的完成确认。
 */
public record WalOrderAppliedProgress(
        int orderSlot, long orderInsertAppliedSeq, long orderUpdateAppliedSeq) {

    public WalOrderAppliedProgress {
        if (orderSlot < 0) {
            throw new IllegalArgumentException("orderSlot must be >= 0: " + orderSlot);
        }
        if (orderInsertAppliedSeq < 0L || orderUpdateAppliedSeq < 0L) {
            throw new IllegalArgumentException(
                    "order applied sequences must be >= 0: "
                            + orderInsertAppliedSeq + "/" + orderUpdateAppliedSeq);
        }
    }
}
