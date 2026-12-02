package com.me.snapshot.dto;

/**
 * 快照文件的外层结构：格式版本 + payload 的 SHA-256 + payload。
 *
 * <p>校验和覆盖的是 {@code payload} 的 <b>紧凑 JSON</b> 字节（与文件是否 pretty-print
 * 无关）。恢复方应使用同样的 {@code JsonMapper} 重新序列化 payload 后比对，而不是
 * 直接对文件中的 payload 片段做哈希。
 */
public record SnapshotFile(
        int formatVersion,
        String checksum,
        SnapshotPayload payload) {

    /**
     * 当前文件格式版本；结构变化时递增。
     *
     * <p>版本 2 在 payload 中新增 {@code replayCheckpoints}：两个 offset-seq topic 在
     * 快照切点的逐分区端位点。
     *
     * <p>版本 3 删除订单簿快照中的 {@code marketBids} / {@code marketAsks}：市价单改为
     * IOC，撮合后不挂单，未成交部分当次撤销并退款，订单簿中不再存在市价挂单。
     *
     * <p>版本 4 删除订单簿快照中的 {@code seenOrderIds}：撮合引擎不再维护已处理
     * orderId 的去重集合，重复冻结回执由委托状态机忽略。
     *
     * <p>版本 5 将订单快照的 {@code quantityScale} / {@code quoteScale} 改名为
     * {@code baseRawScale} / {@code quoteRawScale}，金额规则改为冻结 ceil、成交 floor，
     * 与旧快照的字段和语义均不兼容。
     *
     * <p>版本 6 在 payload 中新增 {@code orderLinkSeqs} / {@code accountLinkSeqs}，
     * 保存全部 send/recv 链路序号；同时账户不再记录 Kafka 输入 offset，
     * {@code inputOffsets} 只保留委托模块的三条输入 topic。
     *
     * <p>版本 7 在 {@code accountLinkSeqs} 中新增 {@code flowId}：资金流水的全局序号
     * 水位，恢复后从该值继续分配，避免 eventId 在重启后与历史数据重复。
     */
    public static final int CURRENT_FORMAT_VERSION = 7;
}
