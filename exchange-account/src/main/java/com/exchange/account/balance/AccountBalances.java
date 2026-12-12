package com.exchange.account.balance;

/**
 * Per-account multi-asset balances: available and frozen amounts indexed by assetId.
 * Single-writer only; all arrays are pre-allocated.
 */
public final class AccountBalances {

    private final long[] available;
    private final long[] frozen;

    public AccountBalances(int assetCount) {
        if (assetCount <= 0) {
            throw new IllegalArgumentException("assetCount must be > 0");
        }
        this.available = new long[assetCount];
        this.frozen = new long[assetCount];
    }

    public void deposit(int assetId, long amount) {
        checkAsset(assetId);
        checkAmount(amount);
        available[assetId] = Math.addExact(available[assetId], amount);
    }

    /** @return false when available balance is insufficient. */
    public boolean freeze(int assetId, long amount) {
        checkAsset(assetId);
        checkAmount(amount);
        if (available[assetId] < amount) {
            return false;
        }
        available[assetId] -= amount;
        frozen[assetId] = Math.addExact(frozen[assetId], amount);
        return true;
    }

    public void unfreeze(int assetId, long amount) {
        checkAsset(assetId);
        checkAmount(amount);
        if (frozen[assetId] < amount) {
            throw new IllegalStateException("unfreeze exceeds frozen: asset=" + assetId);
        }
        frozen[assetId] -= amount;
        available[assetId] = Math.addExact(available[assetId], amount);
    }

    /** Consumes frozen amount for settlement/transfer. */
    public boolean debitFrozen(int assetId, long amount) {
        checkAsset(assetId);
        checkAmount(amount);
        if (frozen[assetId] < amount) {
            return false;
        }
        frozen[assetId] -= amount;
        return true;
    }

    public void credit(int assetId, long amount) {
        checkAsset(assetId);
        checkAmount(amount);
        available[assetId] = Math.addExact(available[assetId], amount);
    }

    /** Restores a snapshot balance (recovery path only). */
    public void restore(int assetId, long availableAmount, long frozenAmount) {
        checkAsset(assetId);
        if (availableAmount < 0L || frozenAmount < 0L) {
            throw new IllegalArgumentException("snapshot balance must be >= 0");
        }
        available[assetId] = availableAmount;
        frozen[assetId] = frozenAmount;
    }

    public long available(int assetId) {
        checkAsset(assetId);
        return available[assetId];
    }

    public long frozen(int assetId) {
        checkAsset(assetId);
        return frozen[assetId];
    }

    public long total(int assetId) {
        return available(assetId) + frozen(assetId);
    }

    public int assetCount() {
        return available.length;
    }

    public void assertInvariants() {
        for (int i = 0; i < available.length; i++) {
            if (available[i] < 0L || frozen[i] < 0L) {
                throw new IllegalStateException(
                        "negative balance: asset=" + i + " available=" + available[i] + " frozen=" + frozen[i]);
            }
        }
    }

    private void checkAsset(int assetId) {
        if (assetId < 0 || assetId >= available.length) {
            throw new IllegalArgumentException("invalid assetId: " + assetId);
        }
    }

    private static void checkAmount(long amount) {
        if (amount <= 0L) {
            throw new IllegalArgumentException("amount must be > 0: " + amount);
        }
    }
}