package com.me.order.dto;

import java.util.List;

/**
 * 委托 offset-seq 批量消息：委托模块处理完一个消费批次后，把该批每条输入记录
 * 与自己的 {@code orderSeq} 的对应关系封装成一条 Kafka 消息，发往
 * {@code me.order.offset-seq-batch}。
 *
 * <p>与撮合对 / 委托历史由同一个模块 committer 按 FIFO 发送；输入 offset 只做诊断水位。
 *
 * <p>Kafka 输入与 Aeron 冻结回执 / 清算链路共用 orderSeq 计数；回溯时应按
 * {@code orderSeq} 排序（并忽略重复提交的同一输入记录）后再重放。
 */
public class OrderOffsetSeqBatch {

    private List<OrderOffsetSeq> msgList = List.of();

    public OrderOffsetSeqBatch() {
    }

    public OrderOffsetSeqBatch(List<OrderOffsetSeq> msgList) {
        setMsgList(msgList);
    }

    public List<OrderOffsetSeq> getMsgList() {
        return msgList == null ? List.of() : List.copyOf(msgList);
    }

    public void setMsgList(List<OrderOffsetSeq> msgList) {
        this.msgList = msgList == null ? List.of() : List.copyOf(msgList);
    }
}
