package com.me.account.apply;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.me.account.dto.AccountApplyResult;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettlementCommand;
import com.me.account.service.AccountSeqWatermarks;
import com.me.account.service.AccountService;
import com.me.kafka.BatchOutput;
import com.me.kafka.FatalState;
import com.me.kafka.ModuleCommitPipeline;
import com.me.metrics.QueueBacklogStats;
import com.me.shared.event.FundsFlowEvent;
import com.me.shared.event.FundsLogType;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** 账户 8 路 Disruptor：8 个子包（含空包）、完成顺序 == opSeq、结果按原 index。 */
class AccountApplyPipelineTest {

    private final AccountService accountService = mock(AccountService.class);
    private final FatalState fatalState = new FatalState();
    private final QueueBacklogStats queues = new QueueBacklogStats(false);
    private final ModuleCommitPipeline commitPipeline = mock(ModuleCommitPipeline.class);
    private final AccountSeqWatermarks seq = new AccountSeqWatermarks();
    private final AccountApplyPipeline pipeline = new AccountApplyPipeline(
            new AccountApplyProperties(true, 64, 64, 5_000L),
            accountService,
            seq,
            fatalState,
            queues);

    @AfterEach
    void tearDown() {
        pipeline.stop();
    }

    @Test
    void completesInOpSeqOrderAcrossSlots() throws Exception {
        when(accountService.apply(any())).thenAnswer(invocation -> {
            FundsCommand command = invocation.getArgument(0);
            return AccountApplyResult.success(flow(command.userId()));
        });
        RecordingCompleter completer = new RecordingCompleter(seq, 3);
        pipeline.setCompleter(completer);
        pipeline.start();

        for (long opSeq = 1; opSeq <= 3; opSeq++) {
            pipeline.dispatchFreeze(opSeq,
                    freezeBatch(opSeq, 16, "BTC-USDT"), output());
        }

        assertTrue(completer.await(10, TimeUnit.SECONDS), "three batches should complete");
        assertEquals(List.of(1L, 2L, 3L), completer.opSeqs());
        assertEquals(16, completer.freezeContexts.get(0).applied().length);
        for (AccountApplyResult applied : completer.freezeContexts.get(0).applied()) {
            assertNotNull(applied);
        }
        assertTrue(awaitInFlightEmpty());
        verify(accountService, times(48)).apply(any());
    }

    @Test
    void singleSlotBatchStillWaitsForEightEmptyPackets() throws Exception {
        when(accountService.apply(any())).thenAnswer(invocation -> {
            FundsCommand command = invocation.getArgument(0);
            return AccountApplyResult.success(flow(command.userId()));
        });
        RecordingCompleter completer = new RecordingCompleter(seq, 1);
        pipeline.setCompleter(completer);
        pipeline.start();

        // 全部命令都在 userId=1 的 slot；其余 7 个 slot 是空包。
        List<FundsCommand> commands = new ArrayList<>();
        for (int index = 0; index < 4; index++) {
            commands.add(command(1L, index));
        }
        pipeline.dispatchFreeze(1L,
                new AeronFreezeCommandsBatch(1L, "BTC-USDT", 1, 0, 0L, commands), output());

        assertTrue(completer.await(10, TimeUnit.SECONDS));
        assertEquals(List.of(1L), completer.opSeqs());
        assertTrue(awaitInFlightEmpty());
        verify(accountService, times(4)).apply(any());
    }

    @Test
    void applyFailureMarksFatalAndStillDrains() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        when(accountService.apply(any())).thenAnswer(invocation -> {
            if (calls.incrementAndGet() == 6) {
                throw new IllegalStateException("boom");
            }
            FundsCommand command = invocation.getArgument(0);
            return AccountApplyResult.success(flow(command.userId()));
        });
        pipeline.setCompleter(new RecordingCompleter(seq, 1));
        pipeline.start();

        pipeline.dispatchFreeze(1L, freezeBatch(1L, 16, "BTC-USDT"), output());

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!pipeline.inFlightEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(1L);
        }
        assertTrue(pipeline.inFlightEmpty(), "failed batch must still release the slot");
        assertTrue(fatalState.isFatal());
    }

    @Test
    void linkSeqGapMarksFatalAndStopsEpilogue() throws Exception {
        when(accountService.apply(any())).thenAnswer(invocation -> {
            FundsCommand command = invocation.getArgument(0);
            return AccountApplyResult.success(flow(command.userId()));
        });
        pipeline.setCompleter(new RecordingCompleter(seq, 1));
        pipeline.start();

        // 期望 linkSeq=1（sendFreezeAckSeq=0），直接投 2：同链路已有在途号但缺 1。
        pipeline.dispatchFreeze(2L, freezeBatch(2L, 2, "BTC-USDT"), output());

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!fatalState.isFatal() && System.nanoTime() < deadline) {
            Thread.sleep(1L);
        }
        assertTrue(fatalState.isFatal(), "link gap must enter fatal");
        assertFalse(pipeline.isRunning(), "epilogue must stop the pipeline on fatal");
    }

    @Test
    void multiUserSettlementIsRejectedForParallelPath() {
        TradeSettlementCommand command = new TradeSettlementCommand("s:1", List.of(new TradeSettlementCommand.SettlementLeg(
                                1L, "USDT", FundsLogType.TRADE_SETTLE_OUT, 100L),
                        new TradeSettlementCommand.SettlementLeg(
                                2L, "BTC", FundsLogType.TRADE_SETTLE_IN, 50L)));
        AeronSettlementBatch batch = new AeronSettlementBatch(
                1L, "BTC-USDT", 1, 0, 0L, List.of(command));
        assertFalse(AccountApplyPipeline.supportsSettleBatch(batch));
    }

    @Test
    void settlesSingleUserBatch() throws Exception {
        when(accountService.settle(any())).thenAnswer(invocation -> {
            TradeSettlementCommand command = invocation.getArgument(0);
            long userId = command.legs().get(0).userId();
            return com.me.account.dto.TradeSettleResult.success(List.of(flow(userId)));
        });
        RecordingCompleter completer = new RecordingCompleter(seq, 1);
        pipeline.setCompleter(completer);
        pipeline.start();

        List<TradeSettlementCommand> commands = new ArrayList<>();
        for (int index = 0; index < 8; index++) {
            commands.add(new TradeSettlementCommand("s:" + index, List.of(new TradeSettlementCommand.SettlementLeg(
                            index + 1L, "USDT", FundsLogType.TRADE_SETTLE_OUT, 100L))));
        }
        pipeline.dispatchSettle(1L,
                new AeronSettlementBatch(1L, "BTC-USDT", 1, 0, 0L, commands), output());

        assertTrue(completer.await(10, TimeUnit.SECONDS));
        assertEquals(1, completer.settleContexts.size());
        assertTrue(awaitInFlightEmpty());
    }

    /** epilogue 在 completer 返回后才减少 in-flight 计数，测试需等它完成。 */
    private boolean awaitInFlightEmpty() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!pipeline.inFlightEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(1L);
        }
        return pipeline.inFlightEmpty();
    }

    private static AeronFreezeCommandsBatch freezeBatch(long linkSeq, int count, String symbol) {
        List<FundsCommand> commands = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            commands.add(command(index + 1L, index));
        }
        return new AeronFreezeCommandsBatch(linkSeq, symbol, 1, 0, 0L, commands);
    }

    private static FundsCommand command(long userId, int index) {
        return new FundsCommand("req:" + index, userId, "USDT", FundsLogType.ORDER_FREEZE, 1_000L, (long) index);
    }

    private static FundsFlowEvent flow(long userId) {
        return new FundsFlowEvent(1L, "req", userId, "USDT",
                FundsLogType.ORDER_FREEZE, 1_000L, 10_000L, 9_000L, 0L, 1_000L,
                1L, Instant.now());
    }

    private BatchOutput output() {
        return BatchOutput.captureAeron("test-account-apply", commitPipeline);
    }

    private static final class RecordingCompleter implements AccountBatchCompleter {

        private final AccountSeqWatermarks seq;
        private final CountDownLatch latch;
        private final List<Long> opSeqs = Collections.synchronizedList(new ArrayList<>());
        private final List<FreezeBatchContext> freezeContexts =
                Collections.synchronizedList(new ArrayList<>());
        private final List<SettleBatchContext> settleContexts =
                Collections.synchronizedList(new ArrayList<>());

        private RecordingCompleter(AccountSeqWatermarks seq, int batches) {
            this.seq = seq;
            this.latch = new CountDownLatch(batches);
        }

        boolean await(long timeout, TimeUnit unit) throws InterruptedException {
            return latch.await(timeout, unit);
        }

        List<Long> opSeqs() {
            return new ArrayList<>(opSeqs);
        }

        @Override
        public void completeFreeze(FreezeBatchContext context) {
            seq.nextSendFreezeAckSeq();
            freezeContexts.add(context);
            opSeqs.add(context.opSeq());
            latch.countDown();
        }

        @Override
        public void completeSettle(SettleBatchContext context) {
            seq.nextSendSettleAckSeq();
            settleContexts.add(context);
            opSeqs.add(context.opSeq());
            latch.countDown();
        }
    }
}
