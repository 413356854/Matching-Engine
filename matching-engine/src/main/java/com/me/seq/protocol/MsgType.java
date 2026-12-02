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
    PUBLISHED_REPORT(19);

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
