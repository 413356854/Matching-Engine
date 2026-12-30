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

    /** eventId 低 48 位流水序号掩码；高 16 位编码 Account Slot（与 FundsFlowRecord.eventId 一致）。 */
    public static final long EVENT_ID_SEQUENCE_MASK = 0x0000FFFFFFFFFFFFL;

    private final int accountCount;
    private final int slotCount;
    /** eventId 高 16 位编码的 Account Slot（独立引擎默认 0；AccountPartitions 按 Slot 传入）。 */
    private final int eventSlot;
    private AccountSlot[] accounts = new AccountSlot[INITIAL_ACCOUNTS];
    private final FundsFlowSink fundsFlow;
    /** 已分配的流水序号（低 48 位）；随 Account 备份 JSON / 二进制快照持久化，重启续号。 */
    private long eventSequence;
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
        this(accountCount, slotCount, 0, FundsFlowSink.NOOP);
    }

    /**
     * @param fundsFlow 资金流水出口；未启用时传 {@link FundsFlowSink#NOOP}
     */
    public AccountEngine(
            int accountCount, int slotCount, FundsFlowSink fundsFlow) {
        this(accountCount, slotCount, 0, fundsFlow);
    }

    /**
     * @param eventSlot eventId 高 16 位编码的 Account Slot（0..65535）；生产由
     *                  {@code AccountPartitions} 按所属 Slot 传入
     */
    public AccountEngine(
            int accountCount, int slotCount, int eventSlot, FundsFlowSink fundsFlow) {
        if (accountCount <= 0 || slotCount <= 0) {
            throw new IllegalArgumentException("accountCount/slotCount must be > 0");
        }
        if (eventSlot < 0 || eventSlot > 0xFFFF) {
            throw new IllegalArgumentException(
                    "eventSlot must be in [0, 65535]: " + eventSlot);
        }
        this.accountCount = accountCount;
        this.slotCount = slotCount;
        this.eventSlot = eventSlot;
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
        if (amount > 0L) {
            // 流水序号是账户状态的确定性计数：无论出口是否启用（备份/回放 NOOP）都推进，
            // 与真实流水一一对应；eventId 由引擎生成并交给出口。
            long eventId = nextEventId();
            if (fundsFlow.enabled()) {
                // 每个账户事件只取一次时间并传给资金流水出口。
                long occurredAtMicros = nowMicros();
                fundsFlow.onFundsFlow(eventId, userId, accountId, FundsOp.DEPOSIT, 0L, 0L,
                        amount, slot.available(accountId), slot.frozen(accountId),
                        occurredAtMicros);
            }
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
        if (result == AccountResult.OK) {
            // 每条冻结命令只取一次时间并传入流水出口；序号不受出口 enabled 影响。
            long eventId = nextEventId();
            if (fundsFlow.enabled()) {
                long occurredAtMicros = nowMicros();
                fundsFlow.onFundsFlow(eventId, userId, accountId, FundsOp.FREEZE, orderId, 0L,
                        amount, slot.available(accountId), slot.frozen(accountId),
                        occurredAtMicros);
            }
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
        if (result == AccountResult.OK) {
            // 每条解冻命令只取一次时间并传入流水出口；序号不受出口 enabled 影响。
            long eventId = nextEventId();
            if (fundsFlow.enabled()) {
                long occurredAtMicros = nowMicros();
                fundsFlow.onFundsFlow(eventId, userId, accountId, FundsOp.RELEASE, orderId, 0L,
                        amount, slot.available(accountId), slot.frozen(accountId),
                        occurredAtMicros);
            }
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
        long debitEventId = nextEventId();
        if (flowEnabled) {
            fundsFlow.onFundsFlow(debitEventId, userId, debitAccountId, FundsOp.SETTLE,
                    orderId, tradeId, debitAmount,
                    slot.available(debitAccountId), slot.frozen(debitAccountId),
                    occurredAtMicros);
        }
        slot.credit(creditAccountId, creditAmount);
        long creditEventId = nextEventId();
        if (flowEnabled) {
            fundsFlow.onFundsFlow(creditEventId, userId, creditAccountId, FundsOp.SETTLE,
                    orderId, tradeId, creditAmount,
                    slot.available(creditAccountId), slot.frozen(creditAccountId),
                    occurredAtMicros);
        }
        CoreMetrics.accountSettlement();
        return AccountResult.OK;
    }

    /**
     * 生成下一个资金流水 eventId：高 16 位 Account Slot + 低 48 位自增序号。
     * 序号是账户状态的一部分（与 {@code MatchingEngine.tradeSequence} 同理），
     * 备份/回放时即使流水出口为 NOOP 也必须推进，保证备份 JSON 中记录的水位与生产一致。
     */
    private long nextEventId() {
        if (eventSequence >= EVENT_ID_SEQUENCE_MASK) {
            throw new IllegalStateException(
                    "account eventId sequence exhausted for slot " + eventSlot);
        }
        eventSequence++;
        return ((long) (eventSlot & 0xFFFF) << 48)
                | (eventSequence & EVENT_ID_SEQUENCE_MASK);
    }

    /** 已分配的流水低 48 位序号（随 Account 备份 JSON / 二进制快照持久化）。 */
    public long eventSequence() {
        return eventSequence;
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
                // v3: 增加持久化的 eventSequence（低 48 位流水序号）；v2 为纯余额快照。
                out.writeInt(3);
                out.writeLong(eventSequence);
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
            if (version != 2 && version != 3) {
                throw new com.exchange.wal.WalCorruptionException(
                        "unsupported account snapshot version: " + version);
            }
            // v2 快照没有流水序号，按旧语义从 0 重新开始；v3 恢复持久化水位。
            long snapshotEventSequence = version == 3 ? in.readLong() : 0L;
            if (snapshotEventSequence < 0L
                    || snapshotEventSequence > EVENT_ID_SEQUENCE_MASK) {
                throw new com.exchange.wal.WalCorruptionException(
                        "invalid account eventSequence in snapshot: " + snapshotEventSequence);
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
            eventSequence = snapshotEventSequence;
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
     * 从备份余额记录恢复全部账户状态（保留当前引擎内存中的 eventSequence；旧备份 JSON 兼容路径）。
     */
    public void restoreStates(List<AccountState> states) {
        restoreStates(states, eventSequence);
    }

    /**
     * 从备份余额记录恢复全部账户状态及持久化流水序号：先完整校验，校验通过后重置并恢复内存。
     */
    public void restoreStates(List<AccountState> states, long eventSequence) {
        if (states == null) {
            throw new WalCorruptionException("account backup state must not be null");
        }
        if (eventSequence < 0L || eventSequence > EVENT_ID_SEQUENCE_MASK) {
            throw new WalCorruptionException(
                    "invalid eventSequence in account backup state: " + eventSequence);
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
        this.eventSequence = eventSequence;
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
