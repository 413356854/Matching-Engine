package com.me.currency.ingress;

import com.me.shared.order.OrderCommand;
import java.util.List;

/**
 * 下单命令未能进入 Kafka 时的拒绝终态记录出口。
 *
 * <p>下单入口的 ack 语义是“命令已进入 ring”，不等待 Kafka / 冻结 / 撮合结果。如果命令在
 * ring → Kafka 这一步被确定丢弃（同步入队失败且重试耗尽），必须留下可查询的终态，否则
 * 客户端按 {@code requestId} 查询只能得到 404，无法区分“从未收到”和“已受理但被丢弃”。
 *
 * <p>实现方把整批命令记录为 {@code REJECTED}，使 {@code GET /orders/by-request-id} 能回退
 * 到历史委托。记录本身失败时只能记日志，不能把异常抛回 ingress 线程。
 */
public interface OrderRejectionRecorder {

    /**
     * 把一批无法投递的命令记录为 {@code REJECTED} 终态。
     *
     * @param symbol   交易对（Kafka key）
     * @param commands 被丢弃的整批命令，顺序与下单顺序一致
     */
    void recordRejected(String symbol, List<OrderCommand> commands);
}
