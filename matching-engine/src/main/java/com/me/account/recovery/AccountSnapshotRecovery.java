package com.me.account.recovery;

import com.me.account.service.AccountOperationService;
import com.me.account.service.AccountSeqWatermarks;
import com.me.account.service.AccountService;
import com.me.snapshot.SnapshotRecoveryException;
import com.me.snapshot.dto.AccountLinkSeqSnapshot;
import com.me.snapshot.dto.SnapshotPayload;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * 账户模块自己的快照恢复：只恢复账户余额、accountSeq 与账户链路水位。
 *
 * <p>快照文件的选择、加载与校验由 {@code com.me.snapshot.SnapshotRecoveryService}
 * 统一完成，再把 {@link SnapshotPayload} 交给本组件；本组件不读文件、不碰 Kafka。
 */
@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class AccountSnapshotRecovery {

    private final AccountService accountService;
    private final AccountOperationService accountOperationService;
    private final AccountSeqWatermarks accountSeqWatermarks;
    private final AccountReplayBaseline replayBaseline;

    public AccountSnapshotRecovery(AccountService accountService,
                                   AccountOperationService accountOperationService,
                                   AccountSeqWatermarks accountSeqWatermarks,
                                   AccountReplayBaseline replayBaseline) {
        this.accountService = accountService;
        this.accountOperationService = accountOperationService;
        this.accountSeqWatermarks = accountSeqWatermarks;
        this.replayBaseline = replayBaseline;
    }

    /**
     * 恢复账户内存状态；快照加载后 accountSeq 必须正好停在快照水位。
     *
     * <p>必须在本模块的 consumer 启动前执行（phase 10）。
     */
    public void restore(SnapshotPayload payload) {
        accountService.restoreAccounts(payload.accounts());
        accountOperationService.restoreSeq(payload.accountSeq());

        AccountLinkSeqSnapshot link = payload.accountLinkSeqs();
        accountSeqWatermarks.restoreFlowId(link.flowId());
        accountSeqWatermarks.restoreRecvDepositSeq(link.recvDepositSeq());
        accountSeqWatermarks.restoreSendDepositResultSeq(link.sendDepositResultSeq());
        accountSeqWatermarks.restoreRecvFreezeSeq(link.recvFreezeSeq());
        accountSeqWatermarks.restoreSendFreezeAckSeq(link.sendFreezeAckSeq());
        accountSeqWatermarks.restoreRecvSettleSeq(link.recvSettleSeq());
        accountSeqWatermarks.restoreSendSettleAckSeq(link.sendSettleAckSeq());

        if (accountOperationService.currentSeq() < payload.accountSeq()) {
            throw new SnapshotRecoveryException(
                    "account snapshot load did not advance accountSeq to the snapshot watermark: "
                            + "accountSeq=" + accountOperationService.currentSeq()
                            + " (snapshot " + payload.accountSeq() + ")");
        }
        // 本模块的 WAL 回放从快照水位 + 1 开始，由 AccountWalReplay 自己读取。
        replayBaseline.restore(payload.accountSeq());
    }
}
