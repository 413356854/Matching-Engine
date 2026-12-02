package com.me.snapshot.dto;

import com.me.account.vo.AccountView;
import com.me.matching.vo.OrderBookSnapshot;
import com.me.order.dto.OrderStateSnapshot;
import java.util.List;

/**
 * 一份备份快照的完整内容。
 *
 * <p>账户、委托、订单簿三个内存结构与两个模块的主序列号、全部链路序列号水位必须来自
 * 同一个静止点。账户的 Aeron 链路恢复依赖 {@code accountLinkSeqs}，不再依赖 Kafka
 * offset；{@code inputOffsets} 现在只保存委托模块的三条 Kafka 输入 topic。
 *
 * <p>{@code orderLinkSeqs} / {@code accountLinkSeqs} 是<b>格式版本 6 起新增</b>的字段：
 * send/recv 链路序号决定恢复后从哪里继续发送、哪些对端消息可以忽略。
 *
 * <p>{@code replayCheckpoints} 记录 offset-seq topic 在切点的端位点：恢复时从这里开始
 * 读取映射，再按 {@code seq} 过滤已经包含在快照里的记录。账户不再记录 Kafka offset 后，
 * 只保留 {@code order-offset-seq}。
 */
public record SnapshotPayload(
        String instanceId,
        String createdAt,
        long accountSeq,
        long orderSeq,
        OrderStateSnapshot orderState,
        List<AccountView> accounts,
        List<OrderBookSnapshot> books,
        OrderLinkSeqSnapshot orderLinkSeqs,
        AccountLinkSeqSnapshot accountLinkSeqs,
        List<TopicPartitionOffset> inputOffsets,
        List<ReplayCheckpoint> replayCheckpoints) {
}
