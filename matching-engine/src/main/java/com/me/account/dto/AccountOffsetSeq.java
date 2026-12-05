package com.me.account.dto;

/**
 * 账户输入与 accountSeq 的映射。
 *
 * <p>账户输入已全部走 Aeron：{@code topic}/{@code partition}/{@code offset} 是 Kafka
 * 输入时代的字段，现在留白（{@code "" / -1 / -1}）；{@code linkSeq} 记录该输入在
 * 对应 Aeron 链路上的序号（冻结 / 清算 / 充提）。
 */
public record AccountOffsetSeq(
        String topic,
        int partition,
        long offset,
        long accountSeq,
        long linkSeq) {

    public AccountOffsetSeq {
        topic = topic == null ? "" : topic;
    }

    /** 一条 Aeron 输入的映射；Kafka 位置留白。 */
    public static AccountOffsetSeq aeron(long accountSeq, long linkSeq) {
        return new AccountOffsetSeq("", -1, -1, accountSeq, linkSeq);
    }
}
