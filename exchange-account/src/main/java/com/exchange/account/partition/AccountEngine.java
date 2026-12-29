package com.exchange.account.partition;

import com.exchange.account.AccountResult;
import com.exchange.account.FundsFlowSink;
import com.exchange.common.history.FundsOp;
import com.exchange.common.metrics.CoreMetrics;
import com.exchange.common.time.HighResClock;
import com.exchange.wal.WalCorruptionException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Account engine: owns per-account {@link AccountSlot} state and routes balance operations.
 *
 * <p>The engine only knows users, currency accounts and balances. It does not know symbols, order sides,
 * order lifecycle state, trade legs or any per-order freeze record. Callers (the order module)
 * compute the currency account and amount to freeze/release/settle and pass them in explicitly.</p>
 *
 * <p>Threading contract: all operations for one account must be serialized by the caller (one
 * worker thread per account-slot group). Cross-account settlement is performed by the caller as
 * two independent single-account calls.</p>
 */
public final class AccountEngine {

    private static final int INITIAL_ACCOUNTS = 16;

    private final int accountCount;
    private final int slotCount;
    private AccountSlot[] accounts = new AccountSlot[INITIAL_ACCOUNTS];
    private final FundsFlowSink fundsFlow;
    private LongIntMap accountToIndex;
    private int userCount;
    /**
     * Concurrent read-only view for management/query endpoints. The worker thread still owns
     * {@link #accountToIndex} and the {@link #accounts} array; this map is only updated when a
     * new account slot is created (or on snapshot restore) so query threads never mutate the
     * worker's hash map.
     */
    private final ConcurrentHashMap<Long, AccountSlot> accountView = new ConcurrentHashMap<>();

    public AccountEngine(int accountCount, int slotCount) {
        this(accountCount, slotCount, FundsFlowSink.NOOP);
    }

    /**
     * @param fundsFlow 资金流水出口；未启用时传 {@link FundsFlowSink#NOOP}
     */
    public AccountEngine(
            int accountCount, int slotCount, FundsFlowSink fundsFlow) {
        if (accountCount <= 0 || slotCount <= 0) {
            throw new IllegalArgumentException("accountCount/slotCount must be > 0");
        }
        this.accountCount = accountCount;
        this.slotCount = slotCount;
        this.accountToIndex = new LongIntMap(INITIAL_ACCOUNTS);
        this.fundsFlow = fundsFlow == null ? FundsFlowSink.NOOP : fundsFlow;
    }

    /** Returns (creating if needed) the account slot for an userId. */
    public AccountSlot account(long userId) {
        if (userId <= 0L) {
            throw new IllegalArgumentException("userId must be > 0");
        }
        int index = accountToIndex.get(userId);
        if (index >= 0) {
            return accounts[index];
        }
        index = userCount++;
        if (index == accounts.length) {
            accounts = java.util.Arrays.copyOf(accounts, accounts.length * 2);
        }
        AccountSlot slot = new AccountSlot(userId, accountCount);
        accounts[index] = slot;
        accountToIndex.put(userId, index);
        accountView.put(userId, slot);
        return slot;
    }

    /**
     * Query-only lookup that never creates an account. Reads may observe a concurrently
     * in-flight balance update (weak snapshot semantics, same as the order live query).
     */
    public AccountSlot findAccount(long userId) {
        if (userId <= 0L) {
            return null;
        }
        return accountView.get(userId);
    }

    /** Logical worker slot for an account (accounts with the same slot index are serialized). */
    public int slotIndex(long userId) {
        return (int) (userId % slotCount);
    }

    public void deposit(long userId, int accountId, long amount) {
        AccountSlot slot = account(userId);
        slot.deposit(accountId, amount);
        if (amount > 0L && fundsFlow.enabled()) {
            // 每个账户事件只取一次时间并传给资金流水出口。
            long occurredAtMicros = nowMicros();
            fundsFlow.onFundsFlow(userId, accountId, FundsOp.DEPOSIT, 0L, 0L, amount,
                    slot.available(accountId), slot.frozen(accountId), occurredAtMicros);
        }
    }

    /**
     * Freezes an explicitly specified account/amount.
     *
     * @return {@link AccountResult#OK} or {@link AccountResult#INSUFFICIENT_FUNDS}
     */
    public byte freeze(long userId, long orderId, int accountId, long amount) {
        AccountSlot slot = account(userId);
        byte result = slot.freeze(accountId, amount);
        if (result == AccountResult.OK && fundsFlow.enabled()) {
            // 每条冻结命令只取一次时间并传入流水出口。
            long occurredAtMicros = nowMicros();
            fundsFlow.onFundsFlow(userId, accountId, FundsOp.FREEZE, orderId, 0L, amount,
                    slot.available(accountId), slot.frozen(accountId), occurredAtMicros);
        }
        return result;
    }

    /**
     * Releases an explicitly specified frozen account/amount.
     *
     * @return {@link AccountResult#OK} or {@link AccountResult#INSUFFICIENT_FUNDS}
     */
    public byte release(long userId, long orderId, int accountId, long amount) {
        AccountSlot slot = account(userId);
        byte result = slot.release(accountId, amount);
        if (result == AccountResult.OK && fundsFlow.enabled()) {
            // 每条解冻命令只取一次时间并传入流水出口。
            long occurredAtMicros = nowMicros();
            fundsFlow.onFundsFlow(userId, accountId, FundsOp.RELEASE, orderId, 0L, amount,
                    slot.available(accountId), slot.frozen(accountId), occurredAtMicros);
        }
        return result;
    }

    /**
     * Applies one account's side of a trade: consumes frozen funds for the debit account and credits
     * the credit account to available balance. The two entries are applied in that order.
     *
     * @return {@link AccountResult#OK} or {@link AccountResult#INSUFFICIENT_FUNDS} (debit failed,
     *         credit not applied)
     */
    public byte settle(
            long userId,
            long tradeId,
            long orderId,
            int debitAccountId,
            long debitAmount,
            int creditAccountId,
            long creditAmount) {
        AccountSlot slot = account(userId);
        byte result = slot.debitFrozen(debitAccountId, debitAmount);
        if (result != AccountResult.OK) {
            return result;
        }
        boolean flowEnabled = fundsFlow.enabled();
        // 一条结算命令产生扣冻结/入账两条流水，共用同一次时钟读取，避免每腿重复 nowMicros()。
        long occurredAtMicros = flowEnabled ? nowMicros() : 0L;
        if (flowEnabled) {
            fundsFlow.onFundsFlow(userId, debitAccountId, FundsOp.SETTLE, orderId, tradeId,
                    debitAmount, slot.available(debitAccountId), slot.frozen(debitAccountId),
                    occurredAtMicros);
        }
        slot.credit(creditAccountId, creditAmount);
        if (flowEnabled) {
            fundsFlow.onFundsFlow(userId, creditAccountId, FundsOp.SETTLE, orderId, tradeId,
                    creditAmount, slot.available(creditAccountId), slot.frozen(creditAccountId),
                    occurredAtMicros);
        }
        CoreMetrics.accountSettlement();
        return AccountResult.OK;
    }

    /** 把当前入站批次产生的资金流水刷出到下游出口（由 Account Slot 在线程批次边界调用）。 */
    public void flushFundsFlow() {
        fundsFlow.flushBatch();
    }

    /** 丢弃当前尚未刷出的资金流水（启动回放结束后使用）。 */
    public void discardFundsFlow() {
        fundsFlow.clearBatch();
    }

    private static long nowMicros() {
        return HighResClock.epochMicros();
    }

    /** Serializes all account state (recovery path; not on the hot path). */
    public byte[] snapshotPayload() {
        try {
            java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
            try (java.io.DataOutputStream out = new java.io.DataOutputStream(bytes)) {
                out.writeInt(2); // snapshot version: balances-only account state
                out.writeInt(userCount);
                for (int i = 0; i < userCount; i++) {
                    accounts[i].writeSnapshot(out);
                }
            }
            return bytes.toByteArray();
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException("failed to serialize account snapshot", e);
        }
    }

    /** Replaces all account state from a snapshot (recovery path). */
    public void restoreSnapshot(byte[] payload) {
        try (java.io.DataInputStream in =
                new java.io.DataInputStream(new java.io.ByteArrayInputStream(payload))) {
            int version = in.readInt();
            if (version != 2) {
                throw new com.exchange.wal.WalCorruptionException(
                        "unsupported account snapshot version: " + version);
            }
            int snapshotAccounts = in.readInt();
            if (snapshotAccounts < 0) {
                throw new com.exchange.wal.WalCorruptionException(
                        "invalid account count in snapshot: " + snapshotAccounts);
            }
            accounts = new AccountSlot[Math.max(INITIAL_ACCOUNTS, snapshotAccounts)];
            accountToIndex = new LongIntMap(Math.max(INITIAL_ACCOUNTS, snapshotAccounts));
            accountView.clear();
            userCount = 0;
            for (int i = 0; i < snapshotAccounts; i++) {
                AccountSlot slot = AccountSlot.restore(in, accountCount);
                accounts[i] = slot;
                accountToIndex.put(slot.userId(), i);
                accountView.put(slot.userId(), slot);
                userCount++;
            }
        } catch (java.io.IOException e) {
            throw new com.exchange.wal.WalCorruptionException("corrupt account snapshot", e);
        }
    }

    // ------------------------------------------------------------------
    // 备份模式内存记录导出/恢复（备份线程写明文 JSON 用）
    // ------------------------------------------------------------------

    /** 单个币种账户余额内存记录。 */
    public record BalanceState(int accountId, long available, long frozen) {
    }

    /** 单个用户的余额内存记录集。 */
    public record AccountState(long userId, List<BalanceState> balances) {

        public AccountState {
            balances = balances == null ? List.of() : List.copyOf(balances);
        }
    }

    /** 导出当前内存中的全部账户余额记录。 */
    public List<AccountState> exportStates() {
        List<AccountState> states = new ArrayList<>(userCount);
        for (int i = 0; i < userCount; i++) {
            AccountSlot slot = accounts[i];
            List<BalanceState> balances = new ArrayList<>(accountCount);
            for (int accountId = 0; accountId < accountCount; accountId++) {
                balances.add(new BalanceState(
                        accountId, slot.available(accountId), slot.frozen(accountId)));
            }
            states.add(new AccountState(slot.userId(), balances));
        }
        return states;
    }

    /**
     * 从备份余额记录恢复全部账户状态：先完整校验，校验通过后重置并恢复内存。
     */
    public void restoreStates(List<AccountState> states) {
        if (states == null) {
            throw new WalCorruptionException("account backup state must not be null");
        }
        Set<Long> seenUsers = new HashSet<>();
        for (AccountState state : states) {
            if (state == null || state.userId() <= 0L) {
                throw new WalCorruptionException("invalid account in account backup state");
            }
            if (!seenUsers.add(state.userId())) {
                throw new WalCorruptionException(
                        "duplicate user in account backup state: userId=" + state.userId());
            }
            List<BalanceState> balances = state.balances();
            if (balances == null || balances.size() != accountCount) {
                throw new WalCorruptionException(
                        "invalid balance count in account backup state: userId=" + state.userId());
            }
            boolean[] seenAccounts = new boolean[accountCount];
            for (BalanceState balance : balances) {
                if (balance == null
                        || balance.accountId() < 0
                        || balance.accountId() >= accountCount
                        || seenAccounts[balance.accountId()]
                        || balance.available() < 0L
                        || balance.frozen() < 0L) {
                    throw new WalCorruptionException(
                            "invalid balance in account backup state: userId=" + state.userId());
                }
                seenAccounts[balance.accountId()] = true;
            }
        }
        accounts = new AccountSlot[Math.max(INITIAL_ACCOUNTS, states.size())];
        accountToIndex = new LongIntMap(Math.max(INITIAL_ACCOUNTS, states.size()));
        accountView.clear();
        userCount = 0;
        for (AccountState state : states) {
            AccountSlot slot = new AccountSlot(state.userId(), accountCount);
            for (BalanceState balance : state.balances()) {
                slot.restoreBalance(balance.accountId(), balance.available(), balance.frozen());
            }
            int index = userCount++;
            accounts[index] = slot;
            accountToIndex.put(state.userId(), index);
            accountView.put(state.userId(), slot);
        }
    }

    public long totalAvailable(int accountId) {
        long total = 0L;
        for (int i = 0; i < userCount; i++) {
            total += accounts[i].available(accountId);
        }
        return total;
    }

    public long totalFrozen(int accountId) {
        long total = 0L;
        for (int i = 0; i < userCount; i++) {
            total += accounts[i].frozen(accountId);
        }
        return total;
    }

    public long total(int accountId) {
        return totalAvailable(accountId) + totalFrozen(accountId);
    }

    public int userCount() {
        return userCount;
    }

    public int slotCount() {
        return slotCount;
    }

    public void assertInvariants() {
        for (int i = 0; i < userCount; i++) {
            accounts[i].assertInvariants();
        }
    }
}
