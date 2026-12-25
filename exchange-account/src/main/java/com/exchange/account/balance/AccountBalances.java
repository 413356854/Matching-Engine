package com.exchange.account.balance;

/**
 * Per-user balances: available and frozen amounts indexed by currency accountId (0=BTC, 1=USDT, 2=ETH).
 * Single-writer only; all arrays are pre-allocated.
 */
public final class AccountBalances {

    private final long[] available;
    private final long[] frozen;

    public AccountBalances(int accountCount) {
        if (accountCount <= 0) {
            throw new IllegalArgumentException("accountCount must be > 0");
        }
        this.available = new long[accountCount];
        this.frozen = new long[accountCount];
    }

    public void deposit(int accountId, long amount) {
        checkAccount(accountId);
        checkAmount(amount);
        available[accountId] = Math.addExact(available[accountId], amount);
    }

    /** @return false when available balance is insufficient. */
    public boolean freeze(int accountId, long amount) {
        checkAccount(accountId);
        checkAmount(amount);
        if (available[accountId] < amount) {
            return false;
        }
        available[accountId] -= amount;
        frozen[accountId] = Math.addExact(frozen[accountId], amount);
        return true;
    }

    public void unfreeze(int accountId, long amount) {
        checkAccount(accountId);
        checkAmount(amount);
        if (frozen[accountId] < amount) {
            throw new IllegalStateException("unfreeze exceeds frozen: account=" + accountId);
        }
        frozen[accountId] -= amount;
        available[accountId] = Math.addExact(available[accountId], amount);
    }

    /** Consumes frozen amount for settlement/transfer. */
    public boolean debitFrozen(int accountId, long amount) {
        checkAccount(accountId);
        checkAmount(amount);
        if (frozen[accountId] < amount) {
            return false;
        }
        frozen[accountId] -= amount;
        return true;
    }

    public void credit(int accountId, long amount) {
        checkAccount(accountId);
        checkAmount(amount);
        available[accountId] = Math.addExact(available[accountId], amount);
    }

    /** Restores a snapshot balance (recovery path only). */
    public void restore(int accountId, long availableAmount, long frozenAmount) {
        checkAccount(accountId);
        if (availableAmount < 0L || frozenAmount < 0L) {
            throw new IllegalArgumentException("snapshot balance must be >= 0");
        }
        available[accountId] = availableAmount;
        frozen[accountId] = frozenAmount;
    }

    public long available(int accountId) {
        checkAccount(accountId);
        return available[accountId];
    }

    public long frozen(int accountId) {
        checkAccount(accountId);
        return frozen[accountId];
    }

    public long total(int accountId) {
        return available(accountId) + frozen(accountId);
    }

    public int accountCount() {
        return available.length;
    }

    public void assertInvariants() {
        for (int i = 0; i < available.length; i++) {
            if (available[i] < 0L || frozen[i] < 0L) {
                throw new IllegalStateException(
                        "negative balance: account=" + i + " available=" + available[i] + " frozen=" + frozen[i]);
            }
        }
    }

    private void checkAccount(int accountId) {
        if (accountId < 0 || accountId >= available.length) {
            throw new IllegalArgumentException("invalid accountId: " + accountId);
        }
    }

    private static void checkAmount(long amount) {
        if (amount <= 0L) {
            throw new IllegalArgumentException("amount must be > 0: " + amount);
        }
    }
}