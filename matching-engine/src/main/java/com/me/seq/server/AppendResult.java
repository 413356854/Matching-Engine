package com.me.seq.server;

import com.me.seq.protocol.Status;

/** WAL_APPEND 的结果。 */
public record AppendResult(long opSeq, long durableOpSeq, Status status, int contentCrc) {

    public boolean ok() {
        return status == Status.OK || status == Status.DUPLICATE;
    }
}
