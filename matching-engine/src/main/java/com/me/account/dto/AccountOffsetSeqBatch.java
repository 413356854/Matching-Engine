package com.me.account.dto;

import java.util.List;

/**
 * 账户输入 → accountSeq 的批量映射，发往 {@code me.account.offset-seq-batch}。
 *
 * <p>每个元素是一条 Aeron 输入（冻结 / 清算 / 充提）：Kafka 位置留白，记录
 * {@code accountSeq} 与输入 {@code linkSeq}。
 */
public class AccountOffsetSeqBatch {

    private List<AccountOffsetSeq> msgList = List.of();

    public AccountOffsetSeqBatch() {
    }

    public AccountOffsetSeqBatch(List<AccountOffsetSeq> msgList) {
        this.msgList = msgList == null ? List.of() : msgList;
    }

    public List<AccountOffsetSeq> getMsgList() {
        return msgList;
    }

    public void setMsgList(List<AccountOffsetSeq> msgList) {
        this.msgList = msgList == null ? List.of() : msgList;
    }
}
