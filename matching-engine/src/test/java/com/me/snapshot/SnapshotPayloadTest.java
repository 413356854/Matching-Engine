package com.me.snapshot;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.me.order.dto.OrderStateSnapshot;
import com.me.snapshot.dto.AccountLinkSeqSnapshot;
import com.me.snapshot.dto.OrderLinkSeqSnapshot;
import com.me.snapshot.dto.ReplayCheckpoint;
import com.me.snapshot.dto.SnapshotPayload;
import com.me.snapshot.dto.TopicPartitionOffset;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

/** 快照 payload 的 JSON 往返：链路序号字段与“账户无 Kafka offset”的新结构。 */
class SnapshotPayloadTest {

    @Test
    void payloadRoundTripsWithLinkSeqSnapshots() throws Exception {
        SnapshotPayload payload = new SnapshotPayload(
                "test-instance",
                Instant.parse("2026-11-25T00:00:00Z").toString(),
                12,
                34,
                new OrderStateSnapshot(List.of(), 1L),
                List.of(),
                List.of(),
                new OrderLinkSeqSnapshot(1, 2, 3, 4),
                new AccountLinkSeqSnapshot(11, 5, 6, 7, 8, 9, 10),
                List.of(new TopicPartitionOffset("me.order.commands-batch", "order", 0, 100)),
                List.of(new ReplayCheckpoint("me.order.offset-seq-batch", 0, 200)));

        byte[] bytes = SnapshotCodec.payloadBytes(payload);
        SnapshotPayload decoded = SnapshotCodec.mapper().readValue(bytes, SnapshotPayload.class);

        assertEquals(payload, decoded);
        assertEquals(1, decoded.orderLinkSeqs().sendFreezeSeq());
        assertEquals(11, decoded.accountLinkSeqs().flowId());
        assertEquals(10, decoded.accountLinkSeqs().sendSettleAckSeq());
        assertEquals(1, decoded.inputOffsets().size());
        assertEquals(1, decoded.replayCheckpoints().size());
    }
}
