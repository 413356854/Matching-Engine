package com.me.seq.protocol;

public enum MsgType {
    WAL_APPEND(1),
    WAL_ACK(2),
    LINK(3),
    WATERMARK_REQ(4),
    WATERMARK_RESP(5),
    READ_REQ(6),
    READ_RESP(7),
    BARRIER_REQ(8),
    BARRIER_RESP(9),
    HELLO(10),
    HELLO_ACK(11),
    HEALTH_REQ(12),
    HEALTH_RESP(13),
    LOOKUP_REQ(14),
    LOOKUP_RESP(15),
    EPOCH_REQ(16),
    EPOCH_RESP(17),
    WM_REPORT(18),
    PUBLISHED_REPORT(19),
    /** 按 logSeq（而不是 opSeq）续读；同一 opSeq 可能对应多条 WAL 记录。 */
    READ_LOG_REQ(20),
    /** 按 (linkType, linkSeq) 区间读取链路参数块；文件名由 linkSeq 区间决定。 */
    READ_LINK_REQ(21),
    /** 读取 ORDER 模块 order/order-opseq-* 输入索引（opSeq → Kafka/Peer 定位）。 */
    READ_ORDER_INDEX_REQ(22);

    private final int id;

    MsgType(int id) {
        this.id = id;
    }

    public int id() {
        return id;
    }

    public static MsgType fromId(int id) {
        for (MsgType value : values()) {
            if (value.id == id) {
                return value;
            }
        }
        throw new IllegalArgumentException("unknown msg type: " + id);
    }
}
