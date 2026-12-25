package com.exchange.admin.service;

import com.exchange.admin.rpc.AccountRpcPort;
import com.exchange.admin.rpc.AccountRpcUnavailableException;
import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;

/**
 * 充值（入金）服务：admin 记录充值流水并把请求转发给账户服务（余额权威）。
 *
 * <p>充值按 {@code userId + accountId} 定位用户的一个币种账户（accountId：0=BTC、1=USDT、2=ETH）。
 * 幂等：同一 {@code requestId} 重复提交直接返回首次结果，不会重复入金。
 * 失败时流水置 FAILED，失败原因落库，便于对账。</p>
 */
@Service
public class DepositService {

    private final AdminUserService userService;
    private final AdminStores.DepositStore depositStore;
    private final AccountRpcPort accountRpc;

    public DepositService(
            AdminUserService userService,
            AdminStores.DepositStore depositStore,
            AccountRpcPort accountRpc) {
        this.userService = userService;
        this.depositStore = depositStore;
        this.accountRpc = accountRpc;
    }

    public AdminDtos.DepositView deposit(long userId, AdminDtos.CreateDepositRequest request) {
        if (request.accountId() == null || request.accountId() < 0) {
            throw new IllegalArgumentException("accountId must be >= 0: " + request.accountId());
        }
        int accountId = request.accountId();
        if (request.amount() <= 0L) {
            throw new IllegalArgumentException("amount must be > 0");
        }
        String requestId = request.requestId() == null || request.requestId().isBlank()
                ? UUID.randomUUID().toString()
                : request.requestId().trim();

        Optional<AdminDtos.DepositView> existing = depositStore.findByRequestId(requestId);
        if (existing.isPresent()) {
            return existing.get();
        }

        AdminDtos.UserView user = userService.requireUser(userId);
        AdminDtos.DepositView pending = depositStore.insert(
                user.id(), accountId, AdminDtos.DEPOSIT_TYPE_SYSTEM_RECHARGE,
                requestId, request.amount());

        AccountRpcPort.DepositAck ack;
        try {
            ack = accountRpc.deposit(user.id(), accountId, request.amount());
        } catch (AccountRpcUnavailableException e) {
            depositStore.markFailed(pending.depositId(), "account service unavailable");
            throw e;
        }
        if (ack.result() != AccountRpcPort.RESULT_OK || ack.accountId() != accountId) {
            String reason = "账户服务拒绝充值: result=" + ack.result()
                    + ", accountId=" + accountId + ", ackAccountId=" + ack.accountId();
            depositStore.markFailed(pending.depositId(), reason);
            throw new IllegalArgumentException(reason);
        }
        depositStore.markApplied(pending.depositId(), ack.available());
        return depositStore.findByRequestId(requestId).orElse(pending);
    }

    public AdminDtos.PageResponse<AdminDtos.DepositView> list(long userId, int page, int size) {
        AdminUserService.validatePage(page, size);
        return new AdminDtos.PageResponse<>(
                depositStore.listDeposits(userId, page, size), page, size,
                depositStore.countDeposits(userId));
    }
}
