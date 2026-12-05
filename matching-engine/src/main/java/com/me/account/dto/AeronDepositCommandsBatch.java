package com.me.account.dto;

import java.util.List;

/**
 * admin → 账户的充值 / 提现命令，经 Aeron 传输。
 *
 * <p>与冻结 / 清算账单一致：{@code linkSeq} 由 admin 侧分配，账户按它推进
 * 「接收系统充提序列号」并去重。命令同时写入序列号模块的 ADMIN/DEPOSIT WAL，
 * 快照恢复后按 WAL 重放；{@code msgList} 当前一次请求一条命令，保留列表是为了
 * 与其它账单的批处理语义一致。
 */
public record AeronDepositCommandsBatch(long linkSeq, List<FundsCommand> msgList) {

    public AeronDepositCommandsBatch {
        if (linkSeq < 1) {
            throw new IllegalArgumentException("linkSeq must be >= 1: " + linkSeq);
        }
        msgList = msgList == null ? List.of() : List.copyOf(msgList);
    }
}
