package com.me.kafka;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import org.junit.jupiter.api.Test;

/** committer 的持久化 gate：查询水位并自行比较 linkSeq，未覆盖时重试。 */
class ModuleCommitPipelineGateTest {

    private final DurabilityGateService gateService = mock(DurabilityGateService.class);
    private final ModuleCommitPipeline pipeline = new ModuleCommitPipeline(
            "test-committer", mock(KafkaClientFactory.class), new FatalState(),
            4, 1, gateService, null);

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

    private static DurabilityGate gate(long linkSeq) {
        return new DurabilityGate(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id(), linkSeq);
    }
}
