package com.me.seq.protocol;

/** 协议常量。所有整数小端。 */
public final class SeqProtocol {

    public static final int CONTROL_MAGIC = 0x53454731;
    public static final int WAL_MAGIC = 0x57414C31;
    public static final int LINK_MAGIC = 0x4C4E4B31;

    public static final int VERSION = 4;

    public static final int CONTROL_HEADER_LEN = 28;
    /** WAL 头：magic(4) version(2) headerLen(2) module/type/link(3) pad(1)
     *  opSeq(8) linkSeq(8) bodyLen(4) crc(4) logSeq(8)。 */
    public static final int WAL_HEADER_LEN = 44;
    public static final int LINK_HEADER_LEN = 56;

    public static final int MAX_RECORD_BYTES = 1 << 20;
    public static final int MAX_PAYLOAD_BYTES = 1 << 20;

    private SeqProtocol() {
    }
}
