package com.exchange.admin.rpc;

import java.util.List;

/**
 * Admin -> 账户服务的只读余额查询端口。
 *
 * <p>余额权威在 exchange-account 进程内存中；admin 通过账户服务 HTTP 端口（默认 9103）
 * 的 {@code GET /api/account/balances?userId=} 读取实时快照，不直接访问账户状态。</p>
 */
public interface AccountBalancePort {

    /**
     * 查询用户各币种余额（最小单位整数）。
     *
     * @throws AccountBalanceUnavailableException 账户服务未启动/超时/响应异常
     */
    List<Balance> balances(long userId);

    /** 单个币种的余额快照。 */
    record Balance(String currency, long available, long frozen) {
    }
}
