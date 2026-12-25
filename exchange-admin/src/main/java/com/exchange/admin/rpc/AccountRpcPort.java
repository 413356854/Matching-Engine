package com.exchange.admin.rpc;

/**
 * Admin -> Account 服务的入金通道端口。
 *
 * <p>账户服务（exchange-account 进程）是余额权威；admin 不能直接改内存余额，只能通过该端口
 * 发起充值请求。请求经 Aeron RPC 进入账户服务的单线程请求循环，与冻结/结算共享同一写序列。</p>
 */
public interface AccountRpcPort {

    /** 与 exchange-account {@code AccountResult.OK} 对齐（RPC 线格式复用同一组结果码）。 */
    byte RESULT_OK = 0;

    DepositAck deposit(long userId, int accountId, long amount);

    /**
     * @param result    结果码（{@link #RESULT_OK} 表示成功）
     * @param accountId 账户服务回显的币种账户 ID（0=BTC、1=USDT、2=ETH）；非法账户为原请求值
     * @param available 充值后该账户可用余额
     */
    record DepositAck(byte result, int accountId, long available) {
    }
}
