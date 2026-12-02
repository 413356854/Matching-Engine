package com.me.seq.protocol;

import java.util.Arrays;
import java.util.Objects;

/** 跨模块链路消息。 */
public record LinkMessage(
        int fromModule,
        int linkType,
        int flags,
        long fromSeq,
        long opSeq,
        int elementIndex,
        int elementCount,
        long fromEpoch,
        byte[] payload) {

    public LinkMessage {
        ModuleId.fromId(fromModule);
        LinkType.fromId(linkType);
        if (fromSeq < 1 || opSeq < 1) {
            throw new IllegalArgumentException("fromSeq/opSeq must be >= 1: fromSeq=" + fromSeq
                    + ", opSeq=" + opSeq);
        }
        if (elementCount < 1 || elementIndex < 0 || elementIndex >= elementCount) {
            throw new IllegalArgumentException("invalid element range: index=" + elementIndex
                    + ", count=" + elementCount);
        }
        if (fromEpoch < 0) {
            throw new IllegalArgumentException("fromEpoch must be >= 0: " + fromEpoch);
        }
        payload = payload == null ? new byte[0] : payload.clone();
        if (payload.length > SeqProtocol.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("payload too large: " + payload.length);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof LinkMessage that)) {
            return false;
        }
        return fromModule == that.fromModule && linkType == that.linkType
                && flags == that.flags && fromSeq == that.fromSeq && opSeq == that.opSeq
                && elementIndex == that.elementIndex && elementCount == that.elementCount
                && fromEpoch == that.fromEpoch && Arrays.equals(payload, that.payload);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(fromModule, linkType, flags, fromSeq, opSeq,
                elementIndex, elementCount, fromEpoch);
        return 31 * result + Arrays.hashCode(payload);
    }
}
