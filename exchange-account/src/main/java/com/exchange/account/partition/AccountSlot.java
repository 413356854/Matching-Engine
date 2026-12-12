package com.exchange.account.partition;

import com.exchange.account.AccountResult;
import com.exchange.account.balance.AccountBalances;
import com.exchange.account.freeze.FreezeRecord;
import com.exchange.account.freeze.OrderFreezeBook;
import com.exchange.account.idempotency.LongHashSet;
import com.exchange.account.settlement.LegType;

/**
 * Per-account state machine (balances + open freeze records). Single-writer only:
 * account operations for a given account must be executed by one thread at a time.
 */
public final class AccountSlot {

    private final long accountId;
    private final int assetCount;
    private final AccountBalances balances;
    private final OrderFreezeBook freezeBook;
    private final LongHashSet processedFreezeIds;
    private final LongHashSet appliedLegKeys;

    public AccountSlot(long accountId, int assetCount, int freezeCapacity, int legCapacity) {
        if (accountId <= 0L) {
            throw new IllegalArgumentException("accountId must be > 0");
        }
        this.accountId = accountId;
        this.assetCount = assetCount;
        this.balances = new AccountBalances(assetCount);
        this.freezeBook = new OrderFreezeBook(freezeCapacity);
        this.processedFreezeIds = new LongHashSet(freezeCapacity);
        this.appliedLegKeys = new LongHashSet(legCapacity);
    }

    public long accountId() {
        return accountId;
    }

    public void deposit(int assetId, long amount) {
        checkAsset(assetId);
        balances.deposit(assetId, amount);
    }

    /** Freezes funds for an order. Duplicate freezeId is an idempotent no-op. */
    public byte freeze(long orderId, long freezeId, int assetId, long amount) {
        if (orderId <= 0L || freezeId <= 0L || amount <= 0L) {
            return AccountResult.INVALID;
        }
        checkAsset(assetId);
        if (processedFreezeIds.contains(freezeId)) {
            return AccountResult.DUPLICATE;
        }
        if (freezeBook.find(orderId) != null) {
            return AccountResult.INVALID;
        }
        if (!balances.freeze(assetId, amount)) {
            return AccountResult.INSUFFICIENT_FUNDS;
        }
        FreezeRecord record = freezeBook.allocate(orderId, freezeId, assetId, amount);
        if (record == null) {
            balances.unfreeze(assetId, amount);
            return AccountResult.CAPACITY;
        }
        processedFreezeIds.add(freezeId);
        return AccountResult.OK;
    }

    /** Releases any remaining frozen funds for an order (cancel / completion). */
    public byte releaseOrder(long orderId) {
        if (orderId <= 0L) {
            return AccountResult.INVALID;
        }
        FreezeRecord record = freezeBook.find(orderId);
        if (record == null) {
            return AccountResult.UNKNOWN_ORDER;
        }
        if (record.remainingFrozen > 0L) {
            balances.unfreeze(record.assetId, record.remainingFrozen);
            record.remainingFrozen = 0L;
        }
        freezeBook.remove(orderId);
        return AccountResult.OK;
    }

    /**
     * Applies one settlement leg. Legs 1/2 consume frozen funds; legs 0/3 credit available.
     * Duplicate (tradeId, legType) is an idempotent no-op.
     */
    public byte settleLeg(long tradeId, byte legType, long orderId, int assetId, long amount) {
        if (tradeId <= 0L || !LegType.isValid(legType) || amount <= 0L) {
            return AccountResult.INVALID;
        }
        checkAsset(assetId);
        long key = (tradeId << 2) | legType;
        if (appliedLegKeys.contains(key)) {
            return AccountResult.DUPLICATE;
        }
        byte result;
        switch (legType) {
            case LegType.BUY_BASE_CREDIT, LegType.SELL_QUOTE_CREDIT -> {
                balances.credit(assetId, amount);
                result = AccountResult.OK;
            }
            case LegType.BUY_QUOTE_DEBIT, LegType.SELL_BASE_DEBIT -> {
                result = consumeFrozen(orderId, assetId, amount);
            }
            default -> result = AccountResult.INVALID;
        }
        if (result == AccountResult.OK) {
            appliedLegKeys.add(key);
        }
        return result;
    }

    private byte consumeFrozen(long orderId, int assetId, long amount) {
        FreezeRecord record = freezeBook.find(orderId);
        if (record == null) {
            return AccountResult.UNKNOWN_ORDER;
        }
        if (record.assetId != assetId) {
            return AccountResult.INVALID;
        }
        if (record.remainingFrozen < amount) {
            return AccountResult.INSUFFICIENT_FROZEN;
        }
        if (!balances.debitFrozen(assetId, amount)) {
            return AccountResult.INSUFFICIENT_FROZEN;
        }
        record.remainingFrozen -= amount;
        if (record.remainingFrozen == 0L) {
            freezeBook.remove(orderId);
        }
        return AccountResult.OK;
    }

    public long available(int assetId) {
        checkAsset(assetId);
        return balances.available(assetId);
    }

    public long frozen(int assetId) {
        checkAsset(assetId);
        return balances.frozen(assetId);
    }

    public long total(int assetId) {
        checkAsset(assetId);
        return balances.total(assetId);
    }

    public int activeFreezes() {
        return freezeBook.activeRecords();
    }

    public void assertInvariants() {
        balances.assertInvariants();
    }

    private void checkAsset(int assetId) {
        if (assetId < 0 || assetId >= assetCount) {
            throw new IllegalArgumentException("invalid assetId: " + assetId);
        }
    }
}