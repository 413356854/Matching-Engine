package com.me.order.mq.aeron;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import com.me.kafka.FatalState;
import com.me.kafka.ModuleCommitPipeline;
import com.me.metrics.QueueBacklogStats;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.shared.event.OrderFreezeResultEvent;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** 2003 接收链路：缺号（帧丢失）必须直接 fatal，不能只 warn 后继续投递。 */
class OrderFreezeAckDispatcherTest {

    private final FatalState fatalState = new FatalState();
    private final OrderSeqWatermarks seq = new OrderSeqWatermarks();
    private final OrderFreezeAckDispatcher dispatcher = new OrderFreezeAckDispatcher(
            mock(OrderOperationService.class),
            mock(ModuleCommitPipeline.class),
            new QueueBacklogStats(false),
            seq,
            fatalState);

    @AfterEach
    void tearDown() {
        dispatcher.stop();
    }

    @Test
    void linkSeqGapMarksFatalAndRejectsFurtherDispatch() {
        dispatcher.start();

        // 接收水位=0，期望 linkSeq=1；直接到达 2 说明 1 已丢失。
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> dispatcher.dispatch(batch(2L)));

        assertTrue(error.getMessage().contains("linkSeq gap"), error.getMessage());
        assertTrue(fatalState.isFatal());
        assertTrue(dispatcher.isFailed());
        assertThrows(IllegalStateException.class, () -> dispatcher.dispatch(batch(3L)));
    }

    private static AeronFreezeResultBatch batch(long linkSeq) {
        return new AeronFreezeResultBatch(linkSeq, "BTC-USDT", 123, 2, 456L,
                List.of(new OrderFreezeResultEvent("freeze:1", 99L, true, null)));
    }
}
