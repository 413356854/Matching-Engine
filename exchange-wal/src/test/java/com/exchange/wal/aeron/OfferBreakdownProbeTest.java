package com.exchange.wal.aeron;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.rpc.OrderSlotBatchCodec;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

class OfferBreakdownProbeTest {

    @Test
    void recordsSetupCopyFrameTailPerFragment() {
        OrderWalConsumerStats stats = new OrderWalConsumerStats();
        OfferBreakdownProbe probe = new OfferBreakdownProbe(stats);
        byte[] payload = new byte[128];
        UnsafeBuffer buffer = probe.bufferFor(payload);

        probe.startAttempt(OrderSlotBatchCodec.Lane.INSERT, System.nanoTime());
        buffer.addressOffset();
        long value = probe.supplier().get(buffer, 0, 64);
        buffer.addressOffset();
        probe.supplier().get(buffer, 0, 64);
        probe.endAttempt(System.nanoTime());
        stats.flush();

        assertThat(value).isZero();
        String json = stats.json(0L, 0L, 0L, 0L, 0, 0, 0);
        assertThat(json).contains(
                "\"offerFragmentsInsert\":2",
                "\"offerFragmentsUpdate\":0",
                "\"flow\":\"order-wal.insert.flush.offer.setup\",\"count\":1,",
                "\"flow\":\"order-wal.insert.flush.offer.copy\",\"count\":2,",
                "\"flow\":\"order-wal.insert.flush.offer.frame\",\"count\":1,",
                "\"flow\":\"order-wal.insert.flush.offer.tail\",\"count\":1,",
                "\"flow\":\"order-wal.update.flush.offer.copy\",\"count\":0,");
    }
}
