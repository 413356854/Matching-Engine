package com.exchange.common.history;

/**
 * 历史写入计数：用于运维观测（是否丢弃、是否重连）。
 *
 * @param enqueued  已入队事件数
 * @param dropped   队列满被丢弃的事件数
 * @param sent      已成功提交到下游的记录数（当前为 Kafka acks=all 确认）
 * @param failed    发送/写入失败次数
 * @param reconnects 连接/重试恢复次数
 */
public record HistoryStats(long enqueued, long dropped, long sent, long failed, long reconnects) {

    public static final HistoryStats EMPTY = new HistoryStats(0L, 0L, 0L, 0L, 0L);

    public HistoryStats plus(long enqueuedDelta, long droppedDelta, long sentDelta,
                             long failedDelta, long reconnectsDelta) {
        return new HistoryStats(
                enqueued + enqueuedDelta, dropped + droppedDelta, sent + sentDelta,
                failed + failedDelta, reconnects + reconnectsDelta);
    }
}
