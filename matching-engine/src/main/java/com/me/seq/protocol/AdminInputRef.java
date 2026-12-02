package com.me.seq.protocol;

/** admin 充提记录。 */
public record AdminInputRef(long recordId, long linkSeq) implements InputRef {

    public AdminInputRef {
        if (recordId < 0 || linkSeq < 0) {
            throw new IllegalArgumentException("invalid admin inputRef: recordId=" + recordId
                    + ", linkSeq=" + linkSeq);
        }
    }

    @Override
    public int kind() {
        return 3;
    }
}
