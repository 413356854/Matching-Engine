package com.me.seq.protocol;

import java.util.List;

/**
 * {@code order/order-opseq-*}.log 的一页索引。
 *
 * <p>同一 opSeq 的多行（journal + 完成记录）保证整组返回，不会被拆到两页；
 * 调用方用 {@code lastOpSeq + 1} 作为下一页游标。
 */
public record OrderIndexPage(List<OrderWalIndexEntry> entries, boolean hasMore, long lastOpSeq) {

    public OrderIndexPage {
        entries = entries == null ? List.of() : List.copyOf(entries);
    }
}
