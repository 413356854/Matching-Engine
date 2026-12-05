package com.me.account;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.account.mq.aeron.AccountQueueGate;
import org.junit.jupiter.api.Test;

/** 账户队列开关默认关闭；关闭状态下才允许清空队列。 */
class AccountQueueGateTest {

    @Test
    void defaultsClosed() {
        AccountQueueGate gate = new AccountQueueGate();

        assertFalse(gate.isReady());
    }

    @Test
    void opensAndCloses() {
        AccountQueueGate gate = new AccountQueueGate();

        gate.setReady(true);
        assertTrue(gate.isReady());

        gate.setReady(false);
        assertFalse(gate.isReady());
    }

    @Test
    void refusesToClearWhileOpen() {
        AccountQueueGate gate = new AccountQueueGate();
        gate.setReady(true);

        assertThrows(IllegalStateException.class, gate::clearQueuedMessages);
    }

    @Test
    void clearsWhenClosedWithoutSubscriptions() {
        AccountQueueGate gate = new AccountQueueGate();

        assertEquals(0, gate.clearQueuedMessages());
    }
}
