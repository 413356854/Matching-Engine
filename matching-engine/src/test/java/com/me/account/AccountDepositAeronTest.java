package com.me.account;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.me.account.dto.AccountApplyResult;
import com.me.account.dto.AccountOffsetSeq;
import com.me.account.dto.AccountOperationResult;
import com.me.account.dto.AeronDepositCommandsBatch;
import com.me.account.dto.FundsCommand;
import com.me.account.mq.AccountOffsetSeqPublisher;
import com.me.account.mq.FundsFlowPublisher;
import com.me.account.mq.SeqInfoPublisher;
import com.me.account.mq.aeron.AccountFreezeAckAeronPublisher;
import com.me.account.service.AccountBatchLock;
import com.me.account.service.AccountSeqWatermarks;
import com.me.account.service.AccountService;
import com.me.account.service.impl.AccountOperationServiceImpl;
import com.me.kafka.BatchOutput;
import com.me.kafka.FatalState;
import com.me.kafka.ModuleCommitPipeline;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.shared.event.FundsFlowEvent;
import com.me.shared.event.FundsLogType;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** admin 充提账单：推进充提接收 / 发送水位 + 账户主序列号，执行入账并生成流水。 */
class AccountDepositAeronTest {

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
    void depositAdvancesSequencesAndEmitsFlow() throws Exception {
        when(accountService.apply(any())).thenReturn(AccountApplyResult.success(flow()));
        AeronDepositCommandsBatch batch = batch(1);
        BatchOutput output = BatchOutput.captureAeron("test-account-deposit", commitPipeline);

        AccountOperationResult result = service.executeDepositCommands(batch, output);

        assertEquals(1, seq.recvDepositSeq());
        assertEquals(1, seq.sendDepositResultSeq());
        assertEquals(1, seq.opSeq());
        assertEquals(1, result.flows().size());
        verify(accountService).apply(any());
        verify(ackPublisher).publishApplyOrder(
                1L, ModuleId.ADMIN, LinkType.DEPOSIT.id(), 1L);
        verify(seqInfoPublisher).bufferManifest(eq(output), eq(1L), eq(1));
        verify(commitPipeline).enqueue(any());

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
    void duplicateDepositIsIgnored() throws Exception {
        when(accountService.apply(any())).thenReturn(AccountApplyResult.success(flow()));
        AeronDepositCommandsBatch batch = batch(1);

        service.executeDepositCommands(batch,
                BatchOutput.captureAeron("first", commitPipeline));
        AccountOperationResult duplicate = service.executeDepositCommands(batch,
                BatchOutput.captureAeron("second", commitPipeline));

        assertTrue(duplicate.flows().isEmpty());
        verify(accountService, times(1)).apply(any());
        verify(ackPublisher, times(1)).publishApplyOrder(
                1L, ModuleId.ADMIN, LinkType.DEPOSIT.id(), 1L);
        assertEquals(1, seq.opSeq());
        assertEquals(1, seq.recvDepositSeq());
        assertEquals(1, seq.sendDepositResultSeq());
    }

    @Test
    void replayDiscardAdvancesReceiveButNotSendWatermark() throws Exception {
        when(accountService.apply(any())).thenReturn(AccountApplyResult.success(flow()));
        AeronDepositCommandsBatch batch = batch(1);

        service.executeDepositCommands(batch, BatchOutput.discard("replay"));

        // 回放只恢复状态：service 的 discard 路径推进接收水位，发送水位由
        // SeqModuleReplayService 按输入 linkSeq 在回放过程中推进（本单测只直调 service）。
        assertEquals(1, seq.recvDepositSeq());
        assertEquals(0, seq.sendDepositResultSeq());
        verifyNoInteractions(ackPublisher);
        verify(accountService).apply(any());
    }

    private static AeronDepositCommandsBatch batch(long linkSeq) {
        return new AeronDepositCommandsBatch(linkSeq,
                List.of(new FundsCommand("admin-deposit:1", 42L, "USDT", FundsLogType.DEPOSIT, 100_000L, 0L)));
    }

    private static FundsFlowEvent flow() {
        return new FundsFlowEvent(1L, "admin-deposit:1", 42L, "USDT",
                FundsLogType.DEPOSIT, 100_000L, 0L, 100_000L, 0L, 0L,
                1L, Instant.parse("2026-11-25T00:00:00Z"));
    }
}
