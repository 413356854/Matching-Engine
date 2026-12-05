package com.me.account.service;

import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

/**
 * 账户模块的序列号变量集合，全部用 {@link AtomicLong} 维护。
 *
 * <p>主序列号 {@link #opSeq()} 由批次入口在 {@code accountLock} 内按输入批次分配；
 * {@link #flowId()} 为每条 {@code FundsFlowEvent} 分配全局唯一序号（替代原先拼接字符串的
 * eventId）；六条链路序号分别对应「系统充提」「委托冻结」「委托结算」的接收与发送方向。
 * 三条链路都已接入 Aeron 序号协议：冻结 / 清算由委托模块发送，充提由 admin 模块发送。
 *
 * <p>发送序号用 {@code next*} 分配（最后已发出的序号）；接收序号用 {@code observe*}
 * 在完整应用后推进（重复 / 过期序号不会回退水位）；{@code restore*} 只允许启动恢复
 * 阶段向前恢复，不允许回退。
 */
@Component
public final class AccountSeqWatermarks {

    /** 操作账户序列号（主序列号）。 */
    private final AtomicLong opSeq = new AtomicLong();

    /** 资金流水序列号：账户模块每产生一条 {@code FundsFlowEvent} 自增一次。 */
    private final AtomicLong flowId = new AtomicLong();

    /** 接收系统充提序列号：最后完整应用的充值 / 提现输入。 */
    private final AtomicLong recvDepositSeq = new AtomicLong();

    /** 发送系统充提序列号：最后已发出的充值 / 提现结果。 */
    private final AtomicLong sendDepositResultSeq = new AtomicLong();

    /** 接收委托冻结序列号：最后完整应用的冻结命令。 */
    private final AtomicLong recvFreezeSeq = new AtomicLong();

    /** 发送委托冻结序列号：最后已发出的冻结回执。 */
    private final AtomicLong sendFreezeAckSeq = new AtomicLong();

    /** 接收委托结算序列号：最后完整应用的结算命令。 */
    private final AtomicLong recvSettleSeq = new AtomicLong();

    /** 发送委托结算序列号：最后已发出的结算回执。 */
    private final AtomicLong sendSettleAckSeq = new AtomicLong();

    public long opSeq() {
        return opSeq.get();
    }

    public long nextOpSeq() {
        return opSeq.incrementAndGet();
    }

    public void restoreOpSeq(long value) {
        restore(opSeq, "accountSeq", value);
    }

    public long flowId() {
        return flowId.get();
    }

    /** 为一条资金流水分配全局序号；重投 / 重放会重新分配新号。 */
    public long nextFlowId() {
        return flowId.incrementAndGet();
    }

    /** 快照恢复：只允许向前恢复到快照记录的流水号水位。 */
    public void restoreFlowId(long value) {
        restore(flowId, "flowId", value);
    }

    public long recvDepositSeq() {
        return recvDepositSeq.get();
    }

    /** 完整应用一条充提输入后推进；重复 / 过期序号不推进。 */
    public long observeRecvDepositSeq(long value) {
        return recvDepositSeq.accumulateAndGet(value, Math::max);
    }

    public void restoreRecvDepositSeq(long value) {
        restore(recvDepositSeq, "recvDepositSeq", value);
    }

    public long sendDepositResultSeq() {
        return sendDepositResultSeq.get();
    }

    public long nextSendDepositResultSeq() {
        return sendDepositResultSeq.incrementAndGet();
    }

    /** WAL 回放：按 DEPOSIT 输入 linkSeq 推进结果水位（只增不减）。 */
    public long observeSendDepositResultSeq(long value) {
        return sendDepositResultSeq.accumulateAndGet(value, Math::max);
    }

    public void restoreSendDepositResultSeq(long value) {
        restore(sendDepositResultSeq, "sendDepositResultSeq", value);
    }

    public long recvFreezeSeq() {
        return recvFreezeSeq.get();
    }

    /** 完整应用一条冻结命令后推进；重复 / 过期序号不推进。 */
    public long observeRecvFreezeSeq(long value) {
        return recvFreezeSeq.accumulateAndGet(value, Math::max);
    }

    public void restoreRecvFreezeSeq(long value) {
        restore(recvFreezeSeq, "recvFreezeSeq", value);
    }

    public long sendFreezeAckSeq() {
        return sendFreezeAckSeq.get();
    }

    public long nextSendFreezeAckSeq() {
        return sendFreezeAckSeq.incrementAndGet();
    }

    /**
     * WAL 回放：应用一条 FREEZE 输入后推进回执发送水位（只增不减）。
     *
     * <p>回放不重复分配 ack 序号，而是跟随输入 linkSeq；即使 ack WAL 缺失（派生回执），
     * 水位也要推进到该输入，后续 live freeze 的 {@code nextFreezeAckSeq} 才能对齐。
     */
    public long observeSendFreezeAckSeq(long value) {
        return sendFreezeAckSeq.accumulateAndGet(value, Math::max);
    }

    public void restoreSendFreezeAckSeq(long value) {
        restore(sendFreezeAckSeq, "sendFreezeAckSeq", value);
    }

    public long recvSettleSeq() {
        return recvSettleSeq.get();
    }

    /** 完整应用一条结算命令后推进；重复 / 过期序号不推进。 */
    public long observeRecvSettleSeq(long value) {
        return recvSettleSeq.accumulateAndGet(value, Math::max);
    }

    public void restoreRecvSettleSeq(long value) {
        restore(recvSettleSeq, "recvSettleSeq", value);
    }

    public long sendSettleAckSeq() {
        return sendSettleAckSeq.get();
    }

    public long nextSendSettleAckSeq() {
        return sendSettleAckSeq.incrementAndGet();
    }

    /** WAL 回放：应用一条 SETTLE 输入后推进结果水位（只增不减）。 */
    public long observeSendSettleAckSeq(long value) {
        return sendSettleAckSeq.accumulateAndGet(value, Math::max);
    }

    public void restoreSendSettleAckSeq(long value) {
        restore(sendSettleAckSeq, "sendSettleAckSeq", value);
    }

    /** 恢复只允许向前跳（失败事务留下的空洞），不允许回退。 */
    private static void restore(AtomicLong target, String name, long value) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " must not be negative: " + value);
        }
        long current = target.get();
        if (value < current) {
            throw new IllegalStateException(name + " cannot move backwards: current="
                    + current + ", requested=" + value);
        }
        target.set(value);
    }
}
