package com.me.seq.protocol;

/** 对端链路消息；elementIndex 用于一条消息拆多片。 */
public record PeerInputRef(int fromModule, int fromLinkType, long fromLinkSeq,
                           int elementIndex, int elementCount) implements InputRef {

    public PeerInputRef {
        ModuleId.fromId(fromModule);
        LinkType.fromId(fromLinkType);
        if (fromLinkSeq < 1) {
            throw new IllegalArgumentException("fromLinkSeq must be >= 1: " + fromLinkSeq);
        }
        if (elementCount < 1 || elementIndex < 0 || elementIndex >= elementCount) {
            throw new IllegalArgumentException("invalid element range: index=" + elementIndex
                    + ", count=" + elementCount);
        }
    }

    @Override
    public int kind() {
        return 2;
    }
}
