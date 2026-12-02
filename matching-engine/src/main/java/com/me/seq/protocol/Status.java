package com.me.seq.protocol;

public enum Status {
    OK(0),
    DUPLICATE(1),
    NOT_READY(2),
    OUT_OF_ORDER(3),
    SEQ_MISMATCH(4),
    WAL_FULL(5),
    IO_ERROR(6),
    CRC_MISMATCH(7),
    UNKNOWN_MODULE(8),
    VERSION_MISMATCH(9),
    CONTENT_MISMATCH(10),
    STALE_EPOCH(11),
    PUBLISHED_NOT_REACHED(12),
    SNAPSHOT_NOT_QUIESCENT(13);

    private final int id;

    Status(int id) {
        this.id = id;
    }

    public int id() {
        return id;
    }

    public static Status fromId(int id) {
        for (Status value : values()) {
            if (value.id == id) {
                return value;
            }
        }
        throw new IllegalArgumentException("unknown status: " + id);
    }
}
