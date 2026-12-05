package com.me.order.service;

import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

/**
 * 委托模块的序列号变量集合，全部用 {@link AtomicLong} 维护。
 *
 * <p>主序列号 {@link #opSeq()} 由批次入口在对应 symbol 的批次锁内按 Kafka 输入记录分配；
 * 四条链路序号分别对应「发往账户的冻结 / 结算命令」和「账户返回的冻结 / 结算回执」。
 * 当前阶段只建立变量、分配与恢复接口，冻结 / 结算链路仍走 Kafka，尚未把链路序号
 * 写进消息，也没有接入 Aeron 序号协议。
 *
 * <p>发送序号用 {@code next*} 分配（最后已发出的序号）；接收序号用 {@code observe*}
 * 在完整应用后推进（重复 / 过期序号不会回退水位）；{@code restore*} 只允许启动恢复
 * 阶段向前恢复，不允许回退。
 */
@Component
public final class OrderSeqWatermarks {

    /** 操作委托序列号（主序列号）。 */
    private final AtomicLong opSeq = new AtomicLong();

    /** 发送账户冻结序列号：最后已发出的冻结链路序号。 */
    private final AtomicLong sendFreezeSeq = new AtomicLong();

    /** 接收账户冻结序列号：最后完整应用的冻结回执链路序号。 */
    private final AtomicLong recvFreezeAckSeq = new AtomicLong();

    /** 发送账户结算序列号：最后已发出的结算链路序号。 */
    private final AtomicLong sendSettleSeq = new AtomicLong();

    /** 接收账户结算序列号：最后完整应用的结算回执链路序号。 */
    private final AtomicLong recvSettleAckSeq = new AtomicLong();

    public long opSeq() {
        return opSeq.get();
    }

    public long nextOpSeq() {
        return opSeq.incrementAndGet();
    }

    public void restoreOpSeq(long value) {
        restore(opSeq, "orderSeq", value);
    }

    public long sendFreezeSeq() {
        return sendFreezeSeq.get();
    }

    public long nextSendFreezeSeq() {
        return sendFreezeSeq.incrementAndGet();
    }

    /**
     * WAL 回放：按记录头里的 linkSeq 推进发送水位（只增不减）。
     *
     * <p>回放的发送计数器不重新分配序号，而是跟随 WAL 中的原始 linkSeq。委托 WAL 按
     * opSeq 读取，而同一 opSeq 区间的 freeze linkSeq 可能因多 symbol 并发分配而乱序，
     * 所以推进取 max，不会回退。
     */
    public long observeSendFreezeSeq(long value) {
        return sendFreezeSeq.accumulateAndGet(value, Math::max);
    }

    public void restoreSendFreezeSeq(long value) {
        restore(sendFreezeSeq, "sendFreezeSeq", value);
    }

    public long recvFreezeAckSeq() {
        return recvFreezeAckSeq.get();
    }

    /** 完整应用一条冻结回执后推进；重复 / 过期序号不推进。 */
    public long observeRecvFreezeAckSeq(long value) {
        return recvFreezeAckSeq.accumulateAndGet(value, Math::max);
    }

    public void restoreRecvFreezeAckSeq(long value) {
        restore(recvFreezeAckSeq, "recvFreezeAckSeq", value);
    }

    public long sendSettleSeq() {
        return sendSettleSeq.get();
    }

    public long nextSendSettleSeq() {
        return sendSettleSeq.incrementAndGet();
    }

    /** WAL 回放：按 SETTLE 记录头里的 linkSeq 推进发送水位（只增不减）。 */
    public long observeSendSettleSeq(long value) {
        return sendSettleSeq.accumulateAndGet(value, Math::max);
    }

    public void restoreSendSettleSeq(long value) {
        restore(sendSettleSeq, "sendSettleSeq", value);
    }

    public long recvSettleAckSeq() {
        return recvSettleAckSeq.get();
    }

    /** 完整应用一条结算回执后推进；重复 / 过期序号不推进。 */
    public long observeRecvSettleAckSeq(long value) {
        return recvSettleAckSeq.accumulateAndGet(value, Math::max);
    }

    public void restoreRecvSettleAckSeq(long value) {
        restore(recvSettleAckSeq, "recvSettleAckSeq", value);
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
