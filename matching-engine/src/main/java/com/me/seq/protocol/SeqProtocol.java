package com.me.seq.protocol;

/** 协议常量。所有整数小端。 */
public final class SeqProtocol {

    public static final int CONTROL_MAGIC = 0x53454731;
    public static final int WAL_MAGIC = 0x57414C31;
    public static final int LINK_MAGIC = 0x4C4E4B31;

    public static final int VERSION = 2;

    public static final int CONTROL_HEADER_LEN = 28;
    public static final int WAL_HEADER_LEN = 48;
    public static final int LINK_HEADER_LEN = 56;

    public static final int MAX_RECORD_BYTES = 1 << 20;
    public static final int MAX_PAYLOAD_BYTES = 1 << 20;

    private SeqProtocol() {
    }
}
