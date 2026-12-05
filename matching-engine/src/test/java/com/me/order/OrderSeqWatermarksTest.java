package com.me.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.me.order.service.OrderSeqWatermarks;
import org.junit.jupiter.api.Test;

/** 委托模块序列号变量：初始值、发送分配、接收推进、恢复单调。 */
class OrderSeqWatermarksTest {

    private final OrderSeqWatermarks seq = new OrderSeqWatermarks();

    @Test
    void startsAtZero() {
        assertEquals(0, seq.opSeq());
        assertEquals(0, seq.sendFreezeSeq());
        assertEquals(0, seq.recvFreezeAckSeq());
        assertEquals(0, seq.sendSettleSeq());
        assertEquals(0, seq.recvSettleAckSeq());
    }

    @Test
    void sendSeqAllocatesPerMessage() {
        assertEquals(1, seq.nextSendFreezeSeq());
        assertEquals(2, seq.nextSendFreezeSeq());
        assertEquals(1, seq.nextSendSettleSeq());
        assertEquals(2, seq.nextSendSettleSeq());
        assertEquals(2, seq.sendFreezeSeq());
        assertEquals(2, seq.sendSettleSeq());
    }

    @Test
    void recvSeqIgnoresDuplicatesAndRegressions() {
        seq.observeRecvFreezeAckSeq(5);
        seq.observeRecvFreezeAckSeq(5);
        seq.observeRecvFreezeAckSeq(4);
        assertEquals(5, seq.recvFreezeAckSeq());

        seq.observeRecvSettleAckSeq(3);
        seq.observeRecvSettleAckSeq(2);
        assertEquals(3, seq.recvSettleAckSeq());
    }

    @Test
    void sendSeqFollowsWalRecordsWithoutRegression() {
        seq.observeSendFreezeSeq(5);
        seq.observeSendFreezeSeq(3);
        seq.observeSendFreezeSeq(5);
        assertEquals(5, seq.sendFreezeSeq());

        seq.observeSendSettleSeq(2);
        seq.observeSendSettleSeq(1);
        assertEquals(2, seq.sendSettleSeq());
    }

    @Test
    void opSeqAllocatesAndRestoresForwardOnly() {
        assertEquals(1, seq.nextOpSeq());
        assertEquals(2, seq.nextOpSeq());

        seq.restoreOpSeq(10);
        assertEquals(10, seq.opSeq());

        assertThrows(IllegalStateException.class, () -> seq.restoreOpSeq(9));
        assertThrows(IllegalArgumentException.class, () -> seq.restoreOpSeq(-1));
    }
}
