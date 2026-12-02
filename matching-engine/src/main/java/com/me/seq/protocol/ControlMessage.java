package com.me.seq.protocol;

import java.util.Arrays;
import java.util.Objects;

/** 序列号服务控制消息（append/ack/control 共用）。 */
public record ControlMessage(
        int msgType,
        int flags,
        long writerEpoch,
        long correlationId,
        byte[] body) {

    public ControlMessage {
        MsgType.fromId(msgType);
        if (writerEpoch < 0) {
            throw new IllegalArgumentException("writerEpoch must be >= 0: " + writerEpoch);
        }
        body = body == null ? new byte[0] : body.clone();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ControlMessage that)) {
            return false;
        }
        return msgType == that.msgType && flags == that.flags
                && writerEpoch == that.writerEpoch && correlationId == that.correlationId
                && Arrays.equals(body, that.body);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(msgType, flags, writerEpoch, correlationId);
        return 31 * result + Arrays.hashCode(body);
    }
}
