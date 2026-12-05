package com.me.account;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.me.account.dto.AccountOffsetSeq;
import com.me.account.dto.AccountOperationResult;
import com.me.account.dto.AeronSettlementBatch;
import com.me.account.dto.TradeSettleResult;
import com.me.account.dto.TradeSettlementCommand;
import com.me.account.mq.AccountOffsetSeqPublisher;
import com.me.account.mq.FundsFlowPublisher;
import com.me.account.mq.SeqInfoPublisher;
import com.me.account.mq.aeron.AccountFreezeAckAeronPublisher;
import com.me.account.service.AccountBatchLock;
import com.me.account.service.AccountSeqWatermarks;
import com.me.account.service.AccountService;
import com.me.account.service.impl.AccountOperationServiceImpl;
import com.me.kafka.BatchOutput;
import com.me.kafka.DurabilityGate;
import com.me.kafka.FatalState;
import com.me.kafka.ModuleCommitPipeline;
import com.me.kafka.SendPackage;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.shared.event.FundsFlowEvent;
import com.me.shared.event.FundsLogType;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** Aeron 清算账单：推进接收序列号 + 账户主序列号，执行账户更新并生成流水。 */
class AccountSettlementAeronTest {

    private final AccountService accountService = mock(AccountService.class);
    private final FundsFlowPublisher flowPublisher = mock(FundsFlowPublisher.class);
    private final AccountOffsetSeqPublisher offsetSeqPublisher =
            mock(AccountOffsetSeqPublisher.class);
    private final AccountFreezeAckAeronPublisher ackPublisher =
            mock(AccountFreezeAckAeronPublisher.class);
    private final SeqInfoPublisher seqInfoPublisher = mock(SeqInfoPublisher.class);
    private final ModuleCommitPipeline commitPipeline = mock(ModuleCommitPipeline.class);
    private final AccountSeqWatermarks seq = new AccountSeqWatermarks();
    private final AccountOperationServiceImpl service = new AccountOperationServiceImpl(
            accountService,
            new AccountBatchLock(),
            flowPublisher,
            offsetSeqPublisher,
            ackPublisher,
            seqInfoPublisher,
            new FatalState(),
            seq);

    @Test
    void settlesBillAdvancesSequencesAndEmitsFlows() throws Exception {
        FundsFlowEvent flow = flow();
        when(accountService.settle(any())).thenReturn(TradeSettleResult.success(List.of(flow)));
        AeronSettlementBatch batch = batch(1);
        BatchOutput output = BatchOutput.captureAeron("test-account-settle", commitPipeline);

        AccountOperationResult result = service.executeSettlements(batch, output);

        assertEquals(1, seq.recvSettleSeq());
        // 强对标：清算没有真实回执，但 sendSettleAckSeq 必须与输入 linkSeq 同号推进。
        assertEquals(1, seq.sendSettleAckSeq());
        assertEquals(1, seq.opSeq());
        assertEquals(List.of(flow), result.flows());
        verify(accountService).settle(any());
        verify(ackPublisher).publishApplyOrder(1L, ModuleId.ORDER, LinkType.SETTLE.id(), 1L);
        verify(seqInfoPublisher).bufferManifest(eq(output), eq(1L), eq(1));
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<FundsFlowEvent>> flows = ArgumentCaptor.forClass(List.class);
        verify(flowPublisher).bufferFlows(eq(output), eq("BTC-USDT"), flows.capture());
        assertEquals(List.of(flow), flows.getValue());
        ArgumentCaptor<SendPackage> pkg = ArgumentCaptor.forClass(SendPackage.class);
        verify(commitPipeline).enqueue(pkg.capture());
        assertGate(pkg.getValue().gate(), 1L);

        ArgumentCaptor<AccountOperationResult> captured =
                ArgumentCaptor.forClass(AccountOperationResult.class);
        verify(offsetSeqPublisher).bufferOffsets(eq(output), captured.capture());
        AccountOffsetSeq offset = captured.getValue().offsets().get(0);
        assertEquals("", offset.topic());
        assertEquals(-1, offset.partition());
        assertEquals(-1, offset.offset());
        assertEquals(1, offset.accountSeq());
        assertEquals(1, offset.linkSeq());
    }

    @Test
    void duplicateBillIsIgnoredWithoutSecondSettlement() throws Exception {
        when(accountService.settle(any()))
                .thenReturn(TradeSettleResult.success(List.of(flow())));
        AeronSettlementBatch batch = batch(1);

        BatchOutput first = BatchOutput.captureAeron("first", commitPipeline);
        service.executeSettlements(batch, first);
        AccountOperationResult duplicate = service.executeSettlements(batch,
                BatchOutput.captureAeron("second", commitPipeline));

        assertEquals(List.of(), duplicate.flows());
        verify(accountService, times(1)).settle(any());
        // 重复批次在分配 opSeq 之前返回，不得再写 apply-order 记录。
        verify(ackPublisher, times(1)).publishApplyOrder(
                1L, ModuleId.ORDER, LinkType.SETTLE.id(), 1L);
        verify(seqInfoPublisher, times(1)).bufferManifest(eq(first), anyLong(), eq(1));
        ArgumentCaptor<SendPackage> pkg = ArgumentCaptor.forClass(SendPackage.class);
        verify(commitPipeline).enqueue(pkg.capture());
        assertGate(pkg.getValue().gate(), 1L);
        assertEquals(1, seq.opSeq());
        assertEquals(1, seq.recvSettleSeq());
        assertEquals(1, seq.sendSettleAckSeq());
    }

    private static void assertGate(DurabilityGate gate, long linkSeq) {
        assertEquals(ModuleId.ORDER, gate.module());
        assertEquals(LinkType.SETTLE.id(), gate.linkType());
        assertEquals(linkSeq, gate.linkSeq());
    }

    private static AeronSettlementBatch batch(long linkSeq) {
        return new AeronSettlementBatch(linkSeq, "BTC-USDT", 123, 2, 456L,
                List.of(new TradeSettlementCommand("settle:1", List.of(new TradeSettlementCommand.SettlementLeg(
                                42L, "USDT", FundsLogType.TRADE_SETTLE_OUT, 1_000L)))));
    }

    private static FundsFlowEvent flow() {
        return new FundsFlowEvent(1L, "settle:1", 42L, "USDT",
                FundsLogType.TRADE_SETTLE_OUT, 1_000L, 10_000L, 9_000L, 5_000L, 6_000L,
                1L, Instant.parse("2026-11-25T00:00:00Z"));
    }
}
