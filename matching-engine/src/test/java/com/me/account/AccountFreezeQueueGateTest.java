package com.me.account;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.me.account.dto.AccountApplyResult;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.FundsCommand;
import com.me.account.mq.AccountOffsetSeqPublisher;
import com.me.account.mq.FundsFlowPublisher;
import com.me.account.mq.SeqInfoPublisher;
import com.me.account.mq.aeron.AccountFreezeAckAeronPublisher;
import com.me.account.mq.aeron.AccountQueueGate;
import com.me.account.service.AccountBatchLock;
import com.me.account.service.AccountSeqWatermarks;
import com.me.account.service.AccountService;
import com.me.account.service.impl.AccountOperationServiceImpl;
import com.me.kafka.BatchOutput;
import com.me.kafka.FatalState;
import com.me.kafka.ModuleCommitPipeline;
import com.me.shared.event.FundsLogType;
import java.util.List;
import org.junit.jupiter.api.Test;

/** 冻结链路：队列关闭时不得产出 2003 回执；回放 discard 路径不受队列开关限制。 */
class AccountFreezeQueueGateTest {

    private final AccountService accountService = mock(AccountService.class);
    /** 默认关闭，模拟回放 / 队列同步期间的账户模块。 */
    private final AccountQueueGate queueGate = new AccountQueueGate();
    private final AccountOperationServiceImpl service = new AccountOperationServiceImpl(
            accountService,
            new AccountBatchLock(),
            mock(FundsFlowPublisher.class),
            mock(AccountOffsetSeqPublisher.class),
            mock(AccountFreezeAckAeronPublisher.class),
            mock(SeqInfoPublisher.class),
            new FatalState(),
            new AccountSeqWatermarks(),
            null,
            queueGate);

    @Test
    void refusesFreezeProductionWhenQueueClosed() {
        AeronFreezeCommandsBatch batch = batch(1);
        BatchOutput output = BatchOutput.captureAeron(
                "test-account-freeze-gate", mock(ModuleCommitPipeline.class));

        assertThrows(IllegalStateException.class,
                () -> service.executeFreezeCommands(batch, output));
        // 开关检查在 apply 之前：关闭时不会产生任何状态修改。
        verify(accountService, never()).apply(any());
    }

    @Test
    void discardReplayBypassesQueueGate() {
        when(accountService.apply(any()))
                .thenReturn(AccountApplyResult.rejected("test"));

        service.executeFreezeCommands(batch(1), BatchOutput.discard("test-replay"));

        verify(accountService).apply(any());
    }

    private static AeronFreezeCommandsBatch batch(long linkSeq) {
        return new AeronFreezeCommandsBatch(linkSeq, "BTC-USDT", 1, 0, 1,
                List.of(new FundsCommand("freeze:1", 1L, "USDT", FundsLogType.ORDER_FREEZE, 1_000L, 1L)));
    }
}
