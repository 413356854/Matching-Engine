package com.me.account.service.impl;

import com.me.account.dto.FundsCommand;
import com.me.account.service.RechargeService;
import com.me.admin.mq.aeron.AdminDepositAeronPublisher;
import com.me.shared.event.FundsLogType;
import java.util.Locale;
import java.util.UUID;
import org.springframework.stereotype.Service;

/**
 * 充值入口实现：生成幂等键，把 {@code DEPOSIT} 命令先写 WAL 再经 Aeron 发给账户模块。
 *
 * <p>返回值仍是 requestId；余额由账户 poller 异步入账。命令的 linkSeq 由
 * {@link AdminDepositAeronPublisher} 分配并同时写入 ADMIN/DEPOSIT WAL，快照恢复后
 * 由账户按 WAL 重放。
 */
@Service
public class RechargeServiceImpl implements RechargeService {

    private final AdminDepositAeronPublisher depositPublisher;

    public RechargeServiceImpl(AdminDepositAeronPublisher depositPublisher) {
        this.depositPublisher = depositPublisher;
    }

    @Override
    public String recharge(long userId, String currency, long amount) {
        String requestId = "admin-deposit-" + UUID.randomUUID();
        FundsCommand command = new FundsCommand(
                requestId,
                userId,
                currency.strip().toUpperCase(Locale.ROOT),
                FundsLogType.DEPOSIT,
                amount,
                0L);
        depositPublisher.publish(command);
        return requestId;
    }
}
