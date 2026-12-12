package com.exchange.account.partition;

import com.exchange.account.AccountResult;
import com.exchange.account.idempotency.LongIntMap;
import com.exchange.account.settlement.LegType;
import com.exchange.account.settlement.SymbolAssets;
import com.exchange.common.metrics.CoreMetrics;
import com.exchange.common.market.Side;

/**
 * Account engine: owns per-account {@link AccountSlot} state and routes account operations.
 *
 * <p>Threading contract (phase 2): all operations for one account must be serialized by the
 * caller (one worker thread per account-slot group). Cross-account {@link #settleTrade}
 * applies legs to both accounts; in phase 5 the order module will dispatch the leg events
 * to the owning account workers, keeping this single-writer rule.</p>
 */
public final class AccountEngine {

    private final int assetCount;
    private final int slotCount;
    private final int maxAccounts;
    private final int freezeCapacityPerAccount;
    private final int legCapacityPerAccount;
    private final SymbolAssets symbolAssets;
    private final AccountSlot[] accounts;
    private LongIntMap accountToIndex;
    private int accountCount;

    public AccountEngine(
            int maxAccounts,
            int assetCount,
            int slotCount,
            SymbolAssets symbolAssets,
            int freezeCapacityPerAccount,
            int legCapacityPerAccount) {
        if (maxAccounts <= 0 || assetCount <= 0 || slotCount <= 0) {
            throw new IllegalArgumentException("maxAccounts/assetCount/slotCount must be > 0");
        }
        this.maxAccounts = maxAccounts;
        this.assetCount = assetCount;
        this.slotCount = slotCount;
        this.symbolAssets = symbolAssets;
        this.freezeCapacityPerAccount = freezeCapacityPerAccount;
        this.legCapacityPerAccount = legCapacityPerAccount;
        this.accounts = new AccountSlot[maxAccounts];
        this.accountToIndex = new LongIntMap(maxAccounts);
    }

    /** Returns (creating if needed) the account slot for an accountId. */
    public AccountSlot account(long accountId) {
        if (accountId <= 0L) {
            throw new IllegalArgumentException("accountId must be > 0");
        }
        int index = accountToIndex.get(accountId);
        if (index >= 0) {
            return accounts[index];
        }
        if (accountCount >= maxAccounts) {
            throw new IllegalStateException("account capacity exhausted: " + maxAccounts);
        }
        index = accountCount++;
        AccountSlot slot = new AccountSlot(
                accountId, assetCount, freezeCapacityPerAccount, legCapacityPerAccount);
        accounts[index] = slot;
        accountToIndex.put(accountId, index);
        return slot;
    }

    /** Logical worker slot for an account (accounts with the same slot index are serialized). */
    public int slotIndex(long accountId) {
        return (int) (accountId % slotCount);
    }

    public void deposit(long accountId, int assetId, long amount) {
        account(accountId).deposit(assetId, amount);
    }

    public byte freeze(long accountId, long orderId, long freezeId, int assetId, long amount) {
        return account(accountId).freeze(orderId, freezeId, assetId, amount);
    }

    /** Freezes funds required by a limit order (buy: quote notional, sell: base quantity). */
    public byte freezeForOrder(
            long accountId, long orderId, long freezeId, int symbolId, byte side, long price, long quantity) {
        if (price <= 0L || quantity <= 0L || !symbolAssets.isRegistered(symbolId)) {
            return AccountResult.INVALID;
        }
        int assetId;
        long amount;
        if (side == Side.BUY.code()) {
            assetId = symbolAssets.quoteAsset(symbolId);
            amount = Math.multiplyExact(price, quantity);
        } else if (side == Side.SELL.code()) {
            assetId = symbolAssets.baseAsset(symbolId);
            amount = quantity;
        } else {
            return AccountResult.INVALID;
        }
        return freeze(accountId, orderId, freezeId, assetId, amount);
    }

    public byte releaseOrder(long accountId, long orderId) {
        return account(accountId).releaseOrder(orderId);
    }

    /**
     * Applies a trade to both accounts: buyer receives base / pays quote (from freeze),
     * seller pays base (from freeze) / receives quote. Debits are applied before credits.
     * Each leg is idempotent by (tradeId, legType).
     */
    public byte settleTrade(
            long tradeId,
            int symbolId,
            long takerOrderId,
            long makerOrderId,
            long takerAccountId,
            long makerAccountId,
            long price,
            long quantity,
            byte takerSide) {
        if (tradeId <= 0L || price <= 0L || quantity <= 0L
                || takerOrderId <= 0L || makerOrderId <= 0L
                || takerAccountId <= 0L || makerAccountId <= 0L
                || (takerSide != Side.BUY.code() && takerSide != Side.SELL.code())) {
            return AccountResult.INVALID;
        }
        if (!symbolAssets.isRegistered(symbolId)) {
            return AccountResult.INVALID;
        }
        int baseAsset = symbolAssets.baseAsset(symbolId);
        int quoteAsset = symbolAssets.quoteAsset(symbolId);
        long notional = Math.multiplyExact(price, quantity);

        boolean takerIsBuyer = takerSide == Side.BUY.code();
        long buyerOrderId = takerIsBuyer ? takerOrderId : makerOrderId;
        long buyerAccountId = takerIsBuyer ? takerAccountId : makerAccountId;
        long sellerOrderId = takerIsBuyer ? makerOrderId : takerOrderId;
        long sellerAccountId = takerIsBuyer ? makerAccountId : takerAccountId;

        byte result = account(buyerAccountId).settleLeg(
                tradeId, LegType.BUY_QUOTE_DEBIT, buyerOrderId, quoteAsset, notional);
        if (!isSuccess(result)) {
            return result;
        }
        result = account(sellerAccountId).settleLeg(
                tradeId, LegType.SELL_BASE_DEBIT, sellerOrderId, baseAsset, quantity);
        if (!isSuccess(result)) {
            return result;
        }
        result = account(buyerAccountId).settleLeg(
                tradeId, LegType.BUY_BASE_CREDIT, buyerOrderId, baseAsset, quantity);
        if (!isSuccess(result)) {
            return result;
        }
        result = account(sellerAccountId).settleLeg(
                tradeId, LegType.SELL_QUOTE_CREDIT, sellerOrderId, quoteAsset, notional);
        if (isSuccess(result)) {
            CoreMetrics.accountSettlement();
            return AccountResult.OK;
        }
        return result;
    }

    private static boolean isSuccess(byte result) {
        return result == AccountResult.OK || result == AccountResult.DUPLICATE;
    }

    /** Serializes all account state (recovery path; not on the hot path). */
    public byte[] snapshotPayload() {
        try {
            java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
            try (java.io.DataOutputStream out = new java.io.DataOutputStream(bytes)) {
                out.writeInt(1); // snapshot version
                out.writeInt(accountCount);
                for (int i = 0; i < accountCount; i++) {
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
            if (version != 1) {
                throw new com.exchange.wal.WalCorruptionException(
                        "unsupported account snapshot version: " + version);
            }
            int snapshotAccounts = in.readInt();
            if (snapshotAccounts < 0 || snapshotAccounts > maxAccounts) {
                throw new com.exchange.wal.WalCorruptionException(
                        "invalid account count in snapshot: " + snapshotAccounts);
            }
            java.util.Arrays.fill(accounts, null);
            accountToIndex = new LongIntMap(maxAccounts);
            accountCount = 0;
            for (int i = 0; i < snapshotAccounts; i++) {
                AccountSlot slot = AccountSlot.restore(
                        in, assetCount, freezeCapacityPerAccount, legCapacityPerAccount);
                accounts[i] = slot;
                accountToIndex.put(slot.accountId(), i);
                accountCount++;
            }
        } catch (java.io.IOException e) {
            throw new com.exchange.wal.WalCorruptionException("corrupt account snapshot", e);
        }
    }

    public long totalAvailable(int assetId) {
        long total = 0L;
        for (int i = 0; i < accountCount; i++) {
            total += accounts[i].available(assetId);
        }
        return total;
    }

    public long totalFrozen(int assetId) {
        long total = 0L;
        for (int i = 0; i < accountCount; i++) {
            total += accounts[i].frozen(assetId);
        }
        return total;
    }

    public long total(int assetId) {
        return totalAvailable(assetId) + totalFrozen(assetId);
    }

    public int accountCount() {
        return accountCount;
    }

    public int slotCount() {
        return slotCount;
    }

    public void assertInvariants() {
        for (int i = 0; i < accountCount; i++) {
            accounts[i].assertInvariants();
        }
    }
}