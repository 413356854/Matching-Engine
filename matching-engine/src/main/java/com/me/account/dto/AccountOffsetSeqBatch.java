package com.me.account.dto;

import java.util.List;

/**
 * 账户 offset-seq 批量消息：账户模块处理完一个消费批次后，把该批每条输入记录
 * 与自己的 {@code accountSeq} 的对应关系封装成一条 Kafka 消息，发往
 * {@code me.account.offset-seq-batch}。
 *
 * <p>与资金流水由同一个模块 committer 按 FIFO 发送；输入 offset 只做诊断水位。
 * 备份快照恢复后按 {@code accountSeq} 顺序回溯/重放这些输入消息。
 *
 * <p>Kafka 输入（充值 / 扣账）与 Aeron 冻结 / 清算链路都用同一个 accountSeq 计数；
 * 回溯时应按 {@code accountSeq} 排序（并忽略重复提交的同一输入记录）后再重放。
 */
public class AccountOffsetSeqBatch {

    private List<AccountOffsetSeq> msgList = List.of();

    public AccountOffsetSeqBatch() {
    }

    public AccountOffsetSeqBatch(List<AccountOffsetSeq> msgList) {
        setMsgList(msgList);
    }

    public List<AccountOffsetSeq> getMsgList() {
        return msgList == null ? List.of() : msgList;
    }

    public void setMsgList(List<AccountOffsetSeq> msgList) {
        this.msgList = msgList == null ? List.of() : List.copyOf(msgList);
    }
}
