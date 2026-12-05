package com.me.account;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.me.account.service.AccountSeqWatermarks;
import org.junit.jupiter.api.Test;

/** 账户模块序列号变量：初始值、发送分配、接收推进、恢复单调。 */
class AccountSeqWatermarksTest {

    private final AccountSeqWatermarks seq = new AccountSeqWatermarks();

    @Test
    void startsAtZero() {
        assertEquals(0, seq.opSeq());
        assertEquals(0, seq.flowId());
        assertEquals(0, seq.recvDepositSeq());
        assertEquals(0, seq.sendDepositResultSeq());
        assertEquals(0, seq.recvFreezeSeq());
        assertEquals(0, seq.sendFreezeAckSeq());
        assertEquals(0, seq.recvSettleSeq());
        assertEquals(0, seq.sendSettleAckSeq());
    }

    @Test
    void sendSeqAllocatesPerMessage() {
        assertEquals(1, seq.nextSendDepositResultSeq());
        assertEquals(2, seq.nextSendDepositResultSeq());
        assertEquals(1, seq.nextSendFreezeAckSeq());
        assertEquals(1, seq.nextSendSettleAckSeq());
        assertEquals(2, seq.sendDepositResultSeq());
        assertEquals(1, seq.sendFreezeAckSeq());
        assertEquals(1, seq.sendSettleAckSeq());
    }

    @Test
    void recvSeqIgnoresDuplicatesAndRegressions() {
        seq.observeRecvDepositSeq(7);
        seq.observeRecvDepositSeq(6);
        assertEquals(7, seq.recvDepositSeq());

        seq.observeRecvFreezeSeq(4);
        seq.observeRecvFreezeSeq(4);
        assertEquals(4, seq.recvFreezeSeq());

        seq.observeRecvSettleSeq(9);
        seq.observeRecvSettleSeq(8);
        assertEquals(9, seq.recvSettleSeq());
    }

    @Test
    void sendSeqFollowsReplayInputsWithoutRegression() {
        seq.observeSendFreezeAckSeq(4);
        seq.observeSendFreezeAckSeq(2);
        assertEquals(4, seq.sendFreezeAckSeq());

        seq.observeSendSettleAckSeq(3);
        seq.observeSendSettleAckSeq(1);
        assertEquals(3, seq.sendSettleAckSeq());

        seq.observeSendDepositResultSeq(6);
        seq.observeSendDepositResultSeq(5);
        assertEquals(6, seq.sendDepositResultSeq());
    }

    @Test
    void flowIdAllocatesPerEventAndRestoresForwardOnly() {
        assertEquals(1, seq.nextFlowId());
        assertEquals(2, seq.nextFlowId());
        assertEquals(2, seq.flowId());

        seq.restoreFlowId(10);
        assertEquals(10, seq.flowId());

        assertThrows(IllegalStateException.class, () -> seq.restoreFlowId(9));
        assertThrows(IllegalArgumentException.class, () -> seq.restoreFlowId(-1));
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
