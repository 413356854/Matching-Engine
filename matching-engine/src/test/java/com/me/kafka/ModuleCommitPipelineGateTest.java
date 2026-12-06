package com.me.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** committer 的持久化 gate：查询水位并自行比较 linkSeq，未覆盖时重试。 */
class ModuleCommitPipelineGateTest {

    private final DurabilityGateService gateService = mock(DurabilityGateService.class);
    private final ModuleCommitPipeline pipeline = new ModuleCommitPipeline(
            "test-committer", mock(KafkaClientFactory.class), new FatalState(),
            4, 1, gateService, null, () -> true, () -> 0L);

    @Test
    void returnsWhenWatermarkCoversLinkSeq() {
        when(gateService.await(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id())).thenReturn(5L);

        pipeline.awaitDurable(gate(5L));

        verify(gateService).await(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id());
    }

    @Test
    void retriesUntilWatermarkCoversLinkSeq() {
        when(gateService.await(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id()))
                .thenReturn(3L, 5L);

        pipeline.awaitDurable(gate(5L));

        verify(gateService, times(2)).await(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id());
    }

    @Test
    void cachedWatermarkSkipsSecondQuery() {
        when(gateService.await(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id())).thenReturn(5L);

        pipeline.awaitDurable(gate(5L));
        pipeline.awaitDurable(gate(5L));

        verify(gateService, times(1)).await(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id());
    }

    @Test
    void refreshesCacheWhenCachedWatermarkIsBehind() {
        when(gateService.await(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id()))
                .thenReturn(3L, 5L);

        pipeline.awaitDurable(gate(3L));
        pipeline.awaitDurable(gate(5L));
        pipeline.awaitDurable(gate(5L));

        verify(gateService, times(2)).await(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id());
    }

    @Test
    void noGateDoesNotQueryWatermark() {
        pipeline.awaitDurable(null);

        verify(gateService, never()).await(any(), anyInt());
    }

    @Test
    void queryFailurePropagates() {
        when(gateService.await(any(), anyInt()))
                .thenThrow(new IllegalStateException("watermark unavailable"));

        assertThrows(IllegalStateException.class, () -> pipeline.awaitDurable(gate(1L)));
    }

    @Test
    void filtersReplayOutputCoveredByArchivedOffsetSeq() {
        ModuleCommitPipeline closed = pipeline(false, 5L);

        assertTrue(closed.shouldFilterReplayOutput(pkg(5)));
        assertFalse(closed.shouldFilterReplayOutput(pkg(6)));
        // 在线批次（opSeq=0）不参与回放过滤。
        assertFalse(closed.shouldFilterReplayOutput(pkg(0)));
    }

    @Test
    void missingArchivedOffsetSeqPassesEverything() {
        ModuleCommitPipeline closed = pipeline(false, 0L);

        assertFalse(closed.shouldFilterReplayOutput(pkg(1)));
    }

    @Test
    void openQueueNeverFilters() {
        ModuleCommitPipeline open = pipeline(true, 5L);

        assertFalse(open.shouldFilterReplayOutput(pkg(1)));
    }

    @Test
    void archivedOffsetSeqIsReadOnce() {
        java.util.concurrent.atomic.AtomicInteger reads =
                new java.util.concurrent.atomic.AtomicInteger();
        ModuleCommitPipeline closed = new ModuleCommitPipeline("test",
                mock(KafkaClientFactory.class), new FatalState(), 4, 1,
                mock(DurabilityGateService.class), null, () -> false, () -> {
                    reads.incrementAndGet();
                    return 5L;
                });

        closed.shouldFilterReplayOutput(pkg(5));
        closed.shouldFilterReplayOutput(pkg(6));

        assertEquals(1, reads.get());
    }

    private static ModuleCommitPipeline pipeline(boolean queueOpen, long archivedOpSeq) {
        return new ModuleCommitPipeline("test", mock(KafkaClientFactory.class),
                new FatalState(), 4, 1, mock(DurabilityGateService.class), null,
                () -> queueOpen, () -> archivedOpSeq);
    }

    private static SendPackage pkg(long opSeq) {
        return new SendPackage("test", List.of(), Map.of(), null, null, opSeq);
    }

    private static DurabilityGate gate(long linkSeq) {
        return new DurabilityGate(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id(), linkSeq);
    }
}
