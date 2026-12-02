package com.me.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.me.kafka.BatchOutput;
import com.me.kafka.DurabilityGate;
import com.me.kafka.FatalState;
import com.me.kafka.ModuleCommitPipeline;
import com.me.kafka.SendPackage;
import com.me.order.dto.OrderFreezeApplyResult;
import com.me.order.mq.MatchPairEventPublisher;
import com.me.order.mq.OrderHistoryPublisher;
import com.me.order.mq.OrderOffsetSeqPublisher;
import com.me.order.mq.aeron.OrderFreezeAeronPublisher;
import com.me.order.mq.aeron.OrderFreezeOfferSender;
import com.me.order.mq.aeron.OrderSettlementAeronPublisher;
import com.me.order.mq.aeron.OrderSettlementOfferSender;
import com.me.order.service.OrderConfigCache;
import com.me.order.service.OrderEntryLocks;
import com.me.order.service.OrderMatchingService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.order.service.OrderService;
import com.me.order.service.OrderSymbolLocks;
import com.me.order.service.impl.OrderOperationServiceImpl;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.shared.event.OrderFreezeResultEvent;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** 委托冻结回执的 Aeron 批次：Kafka 出站前核对 ACCOUNT/FREEZE_ACK 对标序列号。 */
class OrderFreezeAckGateTest {

    private final OrderService orderService = mock(OrderService.class);
    private final OrderMatchingService orderMatchingService = mock(OrderMatchingService.class);
    private final OrderFreezeAeronPublisher freezeAeronPublisher =
            mock(OrderFreezeAeronPublisher.class);
    private final OrderSettlementAeronPublisher settlementAeronPublisher =
            mock(OrderSettlementAeronPublisher.class);
    private final ModuleCommitPipeline commitPipeline = mock(ModuleCommitPipeline.class);
    private final OrderOperationServiceImpl service = new OrderOperationServiceImpl(
            orderService,
            mock(OrderConfigCache.class),
            orderMatchingService,
            new OrderSymbolLocks(List.of("BTC-USDT")),
            new OrderEntryLocks(8),
            freezeAeronPublisher,
            mock(OrderFreezeOfferSender.class),
            settlementAeronPublisher,
            mock(OrderSettlementOfferSender.class),
            mock(MatchPairEventPublisher.class),
            mock(OrderHistoryPublisher.class),
            mock(OrderOffsetSeqPublisher.class),
            new FatalState(),
            new OrderSeqWatermarks());

    @Test
    void enqueuesWithGateThatWaitsForFreezeAckLink() throws Exception {
        when(orderService.onFreezeResult(any(), any()))
                .thenReturn(OrderFreezeApplyResult.ignored("no order"));
        BatchOutput output = BatchOutput.captureAeron("test-order-gate", commitPipeline);

        service.executeFreezeResults(batch(1), output);

        ArgumentCaptor<SendPackage> pkg = ArgumentCaptor.forClass(SendPackage.class);
        verify(commitPipeline).enqueue(pkg.capture());
        DurabilityGate gate = pkg.getValue().gate();
        assertEquals(ModuleId.ACCOUNT, gate.module());
        assertEquals(LinkType.FREEZE_ACK.id(), gate.linkType());
        assertEquals(1L, gate.linkSeq());
    }

    private static AeronFreezeResultBatch batch(long linkSeq) {
        return new AeronFreezeResultBatch(linkSeq, "BTC-USDT", 123, 2, 456L,
                List.of(new OrderFreezeResultEvent("freeze:1", 99L, 42L, "USDT", 1_000L,
                        true, null, Instant.parse("2026-11-25T00:00:00Z"))));
    }
}
