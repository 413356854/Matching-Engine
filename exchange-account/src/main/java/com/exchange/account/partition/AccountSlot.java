package com.exchange.account.partition;

import com.exchange.account.AccountResult;
import com.exchange.account.balance.AccountBalances;

/**
 * Per-user balance state. It owns only available/frozen balances per currency account; it never stores
 * order or trade information and therefore has no order-dependent admission limits.
 * Single-writer only: account operations for a given account must be executed by one thread at a
 * time.
 */
public final class AccountSlot {

    private final long userId;
    private final int accountCount;
    private final AccountBalances balances;

    public AccountSlot(long userId, int accountCount) {
        if (userId <= 0L) {
            throw new IllegalArgumentException("userId must be > 0");
        }
        this.userId = userId;
        this.accountCount = accountCount;
        this.balances = new AccountBalances(accountCount);
    }

    public long userId() {
        return userId;
    }

    public void deposit(int accountId, long amount) {
        balances.deposit(accountId, amount);
    }

    /**
     * Moves available funds to frozen funds.
     *
     * @return {@link AccountResult#OK} or {@link AccountResult#INSUFFICIENT_FUNDS}
     */
    public byte freeze(int accountId, long amount) {
        boolean frozen = balances.freeze(accountId, amount);
        return frozen ? AccountResult.OK : AccountResult.INSUFFICIENT_FUNDS;
    }

    /**
     * Moves the caller-specified frozen amount back to available funds.
     *
     * @return {@link AccountResult#OK} or {@link AccountResult#INSUFFICIENT_FUNDS} when the
     *         account does not have enough frozen funds
     */
    public byte release(int accountId, long amount) {
        if (balances.frozen(accountId) < amount) {
            return AccountResult.INSUFFICIENT_FUNDS;
        }
        balances.unfreeze(accountId, amount);
        return AccountResult.OK;
    }

    /**
     * Consumes frozen funds for a settlement debit.
     *
     * @return {@link AccountResult#OK} or {@link AccountResult#INSUFFICIENT_FUNDS}
     */
    public byte debitFrozen(int accountId, long amount) {
        boolean debited = balances.debitFrozen(accountId, amount);
        return debited ? AccountResult.OK : AccountResult.INSUFFICIENT_FUNDS;
    }

    /** Adds settled funds to available balance. */
    public void credit(int accountId, long amount) {
        balances.credit(accountId, amount);
    }

    public long available(int accountId) {
        return balances.available(accountId);
    }

    public long frozen(int accountId) {
        return balances.frozen(accountId);
    }

    public long total(int accountId) {
        return balances.total(accountId);
    }

    public void assertInvariants() {
        balances.assertInvariants();
    }

    /** 恢复单个币种账户余额（备份模式内存记录恢复路径）。 */
    public void restoreBalance(int accountId, long availableAmount, long frozenAmount) {
        balances.restore(accountId, availableAmount, frozenAmount);
    }

    public void writeSnapshot(java.io.DataOutputStream out) throws java.io.IOException {
        out.writeLong(userId);
        out.writeInt(accountCount);
        for (int account = 0; account < accountCount; account++) {
            out.writeLong(balances.available(account));
            out.writeLong(balances.frozen(account));
        }
    }

    public static AccountSlot restore(
            java.io.DataInputStream in, int accountCount) throws java.io.IOException {
        long userId = in.readLong();
        int snapshotAccountCount = in.readInt();
        if (snapshotAccountCount != accountCount) {
            throw new java.io.IOException("snapshot accountCount mismatch: " + snapshotAccountCount);
        }
        AccountSlot slot = new AccountSlot(userId, accountCount);
        for (int account = 0; account < accountCount; account++) {
            long available = in.readLong();
            long frozen = in.readLong();
            slot.balances.restore(account, available, frozen);
        }
        return slot;
    }
}
