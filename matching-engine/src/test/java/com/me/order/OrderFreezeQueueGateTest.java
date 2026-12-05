package com.me.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.me.account.dto.FundsCommand;
import com.me.currency.vo.CurrencyView;
import com.me.currency.vo.TradingPairView;
import com.me.kafka.BatchOutput;
import com.me.kafka.FatalState;
import com.me.kafka.ModuleCommitPipeline;
import com.me.order.dto.OrderApplyResult;
import com.me.order.mq.MatchPairEventPublisher;
import com.me.order.mq.OrderHistoryPublisher;
import com.me.order.mq.OrderOffsetSeqPublisher;
import com.me.order.mq.aeron.OrderFreezeAeronPublisher;
import com.me.order.mq.aeron.OrderFreezeOfferSender;
import com.me.order.mq.aeron.OrderQueueGate;
import com.me.order.mq.aeron.OrderSettlementAeronPublisher;
import com.me.order.mq.aeron.OrderSettlementOfferSender;
import com.me.order.service.OrderConfigCache;
import com.me.order.service.OrderEntryLocks;
import com.me.order.service.OrderMatchingService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.order.service.OrderService;
import com.me.order.service.OrderSymbolLocks;
import com.me.order.service.impl.OrderOperationServiceImpl;
import com.me.shared.event.FundsLogType;
import com.me.shared.order.OrderCommand;
import com.me.shared.order.OrderCommandBatch;
import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderType;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

/** 委托冻结链路：队列关闭时不得分配 sendFreezeSeq / 产出 2002 账单。 */
class OrderFreezeQueueGateTest {

    private final OrderService orderService = mock(OrderService.class);
    private final OrderConfigCache configCache = mock(OrderConfigCache.class);
    private final OrderFreezeAeronPublisher freezePublisher = mock(OrderFreezeAeronPublisher.class);
    private final OrderSeqWatermarks watermarks = new OrderSeqWatermarks();
    /** 默认关闭，模拟回放 / 队列同步期间的委托模块。 */
    private final OrderQueueGate queueGate = new OrderQueueGate();
    private final OrderOperationServiceImpl service = new OrderOperationServiceImpl(
            orderService,
            configCache,
            mock(OrderMatchingService.class),
            new OrderSymbolLocks(List.of("BTC-USDT")),
            new OrderEntryLocks(8),
            freezePublisher,
            mock(OrderFreezeOfferSender.class),
            mock(OrderSettlementAeronPublisher.class),
            mock(OrderSettlementOfferSender.class),
            mock(MatchPairEventPublisher.class),
            mock(OrderHistoryPublisher.class),
            mock(OrderOffsetSeqPublisher.class),
            new FatalState(),
            watermarks,
            queueGate);

    @Test
    void refusesFreezeProductionWhenQueueClosed() {
        when(configCache.pair("BTC-USDT")).thenReturn(pair());
        when(configCache.currency("BTC")).thenReturn(currency("BTC", 8));
        when(configCache.currency("USDT")).thenReturn(currency("USDT", 6));
        when(orderService.apply(any())).thenReturn(OrderApplyResult.success(null,
                new FundsCommand("freeze:1", 1L, "USDT", FundsLogType.ORDER_FREEZE, 1_000L, 1L)));

        assertThrows(IllegalStateException.class,
                () -> service.executeCommands(List.of(record()), output()));

        // 冻结账单没有产出，也没有分配 sendFreezeSeq。
        verify(freezePublisher, never()).prepareFreeze(any(), anyLong(), any(), any());
        assertEquals(0L, watermarks.sendFreezeSeq());
    }

    private static ConsumerRecord<String, OrderCommandBatch> record() {
        OrderCommand command = new OrderCommand("req-1", 1L, 1L, "BTC-USDT",
                OrderSide.BUY, OrderType.LIMIT, 10_000L, 100L);
        return new ConsumerRecord<>("me.order.commands-batch", 0, 0L, "BTC-USDT",
                new OrderCommandBatch(List.of(command)));
    }

    private static BatchOutput output() {
        return BatchOutput.captureAeron("test-order-freeze-gate",
                mock(ModuleCommitPipeline.class));
    }

    private static TradingPairView pair() {
        return new TradingPairView(1L, "BTC-USDT", "BTC", "USDT", 2, 8,
                1L, 1L, 0, 0, 1, 0);
    }

    private static CurrencyView currency(String code, int rawScale) {
        return new CurrencyView(1L, code, code, 2, rawScale, 1, 0);
    }
}
