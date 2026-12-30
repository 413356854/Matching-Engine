package com.exchange.account.partition;

import com.exchange.account.FundsFlowSink;
import com.exchange.common.routing.SlotRouter;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.IntFunction;

/**
 * Account Slot 池：按 {@code userId mod slotCount} 把账户拆到 N 个相互独立的
 * {@link AccountEngine} 上（每个 Slot 一个 Account Worker 线程）。
 *
 * <p>一个账户永远只属于一个 Account Slot，因此该账户的余额只有一个写线程。Account 只保存
 * 余额；冻结币种账户/金额由调用方（Order）计算并随命令传入，Account 不保存订单信息。</p>
 *
 * <p>两类调用者：</p>
 * <ul>
 *   <li><b>本 Slot 的 Account Worker</b>直接调用 {@link #engine(int)}，由单线程保证串行；</li>
 *   <li><b>in-process / 管理面</b>调用本类的门面方法（{@code deposit}/{@code freeze}/
 *       {@code release}/{@code settle}），按账户路由到所属 Slot，并用每个 Slot 的一把锁串行化。</li>
 * </ul>
 */
public final class AccountPartitions {

    private final int slotCount;
    private final int accountCount;
    private final AccountEngine[] engines;
    private final FundsFlowSink[] fundsFlowSinks;
    private final ReentrantLock[] locks;

    /**
     * @param slotCount        Account Slot 数（&gt;= 1；1 表示退化为单线程串行）
     * @param accountCount       币种账户数（0=BTC、1=USDT、2=ETH）
     * @param fundsFlowSinks     每个 Account Slot 的资金流水出口工厂（可为 {@code null}）
     */
    public AccountPartitions(
            int slotCount,
            int accountCount,
            IntFunction<FundsFlowSink> fundsFlowSinks) {
        SlotRouter.checkSlotCount(slotCount);
        this.slotCount = slotCount;
        this.accountCount = accountCount;
        this.engines = new AccountEngine[slotCount];
        this.fundsFlowSinks = new FundsFlowSink[slotCount];
        this.locks = new ReentrantLock[slotCount];
        for (int slot = 0; slot < slotCount; slot++) {
            FundsFlowSink sink = fundsFlowSinks == null ? null : fundsFlowSinks.apply(slot);
            this.fundsFlowSinks[slot] = sink;
            // 每个 Slot 的引擎内部只有一个归属组（slotCount=1），slotIndex 不再参与路由；
            // eventSlot 传入真实 Account Slot，用于生成高 16 位为 Slot 的持久化 eventId。
            engines[slot] = new AccountEngine(accountCount, 1, slot, sink);
            locks[slot] = new ReentrantLock();
        }
    }

    public AccountPartitions(
            int slotCount,
            int accountCount) {
        this(slotCount, accountCount, slot -> FundsFlowSink.NOOP);
    }

    public int slotCount() {
        return slotCount;
    }

    /** 币种账户数（0=BTC、1=USDT、2=ETH）。 */
    public int accountCount() {
        return accountCount;
    }

    /** 该 Account Slot 的引擎实际使用的资金流水出口。 */
    public FundsFlowSink fundsFlowSink(int slot) {
        if (slot < 0 || slot >= slotCount) {
            throw new IllegalArgumentException("account slot out of range: " + slot);
        }
        return fundsFlowSinks[slot];
    }

    /**
     * 查询接口用：返回用户所属 Account Slot 的余额视图，不存在返回 {@code null} 且不创建账户。
     * 与写入并发时读取结果可能有轻微延迟/不一致（实时查询语义）。
     */
    public AccountSlot findAccount(long userId) {
        if (userId <= 0L) {
            return null;
        }
        return engines[slotOf(userId)].findAccount(userId);
    }

    /** 账户所属 Account Slot。 */
    public int slotOf(long userId) {
        return SlotRouter.accountSlot(userId, slotCount);
    }

    /** 该 Slot 是否拥有这个账户（用于测试/管理面路由校验）。 */
    public boolean owns(int slot, long userId) {
        return slot >= 0 && slot < slotCount && slotOf(userId) == slot;
    }

    /** 指定 Slot 的账户引擎（仅供该 Slot 的 Account Worker 单线程使用）。 */
    public AccountEngine engine(int slot) {
        if (slot < 0 || slot >= slotCount) {
            throw new IllegalArgumentException("invalid slot: " + slot + " (slotCount=" + slotCount + ")");
        }
        return engines[slot];
    }

    /** 账户所属的账户引擎（无锁；跨线程写必须走本类门面方法）。 */
    public AccountEngine engineFor(long userId) {
        return engine(slotOf(userId));
    }

    /** 账户状态（无锁快照；用于测试/管理面查询，不要与写请求并发使用）。 */
    public AccountSlot account(long userId) {
        return engineFor(userId).account(userId);
    }

    public void deposit(long userId, int accountId, long amount) {
        int slot = slotOf(userId);
        ReentrantLock lock = locks[slot];
        lock.lock();
        try {
            engines[slot].deposit(userId, accountId, amount);
        } finally {
            try {
                engines[slot].flushFundsFlow();
            } finally {
                lock.unlock();
            }
        }
    }

    public byte freeze(long userId, long orderId, int accountId, long amount) {
        int slot = slotOf(userId);
        ReentrantLock lock = locks[slot];
        lock.lock();
        try {
            return engines[slot].freeze(userId, orderId, accountId, amount);
        } finally {
            try {
                engines[slot].flushFundsFlow();
            } finally {
                lock.unlock();
            }
        }
    }

    public byte release(long userId, long orderId, int accountId, long amount) {
        int slot = slotOf(userId);
        ReentrantLock lock = locks[slot];
        lock.lock();
        try {
            return engines[slot].release(userId, orderId, accountId, amount);
        } finally {
            try {
                engines[slot].flushFundsFlow();
            } finally {
                lock.unlock();
            }
        }
    }

    /** 单账户结算（路由到账户所属 Slot）。 */
    public byte settle(
            long userId,
            long tradeId,
            long orderId,
            int debitAccountId,
            long debitAmount,
            int creditAccountId,
            long creditAmount) {
        int slot = slotOf(userId);
        ReentrantLock lock = locks[slot];
        lock.lock();
        try {
            return engines[slot].settle(
                    userId, tradeId, orderId,
                    debitAccountId, debitAmount, creditAccountId, creditAmount);
        } finally {
            try {
                engines[slot].flushFundsFlow();
            } finally {
                lock.unlock();
            }
        }
    }

    /** 全 Slot 可用余额合计。 */
    public long totalAvailable(int accountId) {
        long total = 0L;
        for (AccountEngine engine : engines) {
            total += engine.totalAvailable(accountId);
        }
        return total;
    }

    /** 全 Slot 冻结余额合计。 */
    public long totalFrozen(int accountId) {
        long total = 0L;
        for (AccountEngine engine : engines) {
            total += engine.totalFrozen(accountId);
        }
        return total;
    }

    public long total(int accountId) {
        return totalAvailable(accountId) + totalFrozen(accountId);
    }

    public int userCount() {
        int count = 0;
        for (AccountEngine engine : engines) {
            count += engine.userCount();
        }
        return count;
    }

    public void assertInvariants() {
        for (AccountEngine engine : engines) {
            engine.assertInvariants();
        }
    }
}
