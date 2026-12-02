package com.me.seq.protocol;

import java.util.Arrays;
import java.util.Objects;

/** 一条链路消息（可拆多片）。 */
public record AeronWalOutput(int streamId, long linkSeq, int elementIndex,
                             int elementCount, byte[] payload) implements WalOutput {

    public AeronWalOutput {
        if (streamId <= 0 || linkSeq < 1) {
            throw new IllegalArgumentException("invalid aeron output: streamId=" + streamId
                    + ", linkSeq=" + linkSeq);
        }
        if (elementCount < 1 || elementIndex < 0 || elementIndex >= elementCount) {
            throw new IllegalArgumentException("invalid element range: index=" + elementIndex
                    + ", count=" + elementCount);
        }
        payload = payload == null ? new byte[0] : payload.clone();
        if (payload.length > SeqProtocol.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("aeron payload too large: " + payload.length);
        }
    }

    @Override
    public int kind() {
        return 2;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof AeronWalOutput aeron)) {
            return false;
        }
        return streamId == aeron.streamId && linkSeq == aeron.linkSeq
                && elementIndex == aeron.elementIndex && elementCount == aeron.elementCount
                && Arrays.equals(payload, aeron.payload);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(streamId, linkSeq, elementIndex, elementCount);
        result = 31 * result + Arrays.hashCode(payload);
        return result;
    }
}
