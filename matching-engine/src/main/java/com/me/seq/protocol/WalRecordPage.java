package com.me.seq.protocol;

import java.util.List;

/**
 * 按 opSeq 读取的一页 WAL 原始 frame。
 *
 * <p>序列号模块保证同一 opSeq 的多条记录（如 APPLY_ORDER journal + 冻结回执）落在
 * 同一页；调用方用 {@link #lastOpSeq()} + 1 作为下一页游标逐页回放，避免把整段
 * WAL 堆积到内存。
 *
 * @param records    本页原始记录（按 opSeq 升序）
 * @param hasMore    后面是否还有记录
 * @param lastOpSeq  本页最后一条记录的 opSeq；空页为请求的 fromOpSeq - 1
 */
public record WalRecordPage(List<byte[]> records, boolean hasMore, long lastOpSeq) {

    public WalRecordPage {
        records = List.copyOf(records);
    }
}
