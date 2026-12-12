package com.exchange.account.settlement;

/** Symbol -> (base asset, quote asset) registry used for freeze/settlement. */
public final class SymbolAssets {

    private final int[] baseAssets;
    private final int[] quoteAssets;
    private final int assetCount;

    public SymbolAssets(int symbolCount, int assetCount) {
        if (symbolCount <= 0 || assetCount <= 0) {
            throw new IllegalArgumentException("symbolCount/assetCount must be > 0");
        }
        this.baseAssets = new int[symbolCount];
        this.quoteAssets = new int[symbolCount];
        java.util.Arrays.fill(baseAssets, -1);
        java.util.Arrays.fill(quoteAssets, -1);
        this.assetCount = assetCount;
    }

    public void register(int symbolId, int baseAssetId, int quoteAssetId) {
        checkSymbol(symbolId);
        if (baseAssetId < 0 || baseAssetId >= assetCount || quoteAssetId < 0 || quoteAssetId >= assetCount) {
            throw new IllegalArgumentException("invalid asset id");
        }
        if (baseAssetId == quoteAssetId) {
            throw new IllegalArgumentException("base and quote asset must differ");
        }
        baseAssets[symbolId] = baseAssetId;
        quoteAssets[symbolId] = quoteAssetId;
    }

    public int baseAsset(int symbolId) {
        checkRegistered(symbolId);
        return baseAssets[symbolId];
    }

    public int quoteAsset(int symbolId) {
        checkRegistered(symbolId);
        return quoteAssets[symbolId];
    }

    public boolean isRegistered(int symbolId) {
        return symbolId >= 0 && symbolId < baseAssets.length && baseAssets[symbolId] >= 0;
    }

    private void checkSymbol(int symbolId) {
        if (symbolId < 0 || symbolId >= baseAssets.length) {
            throw new IllegalArgumentException("invalid symbolId: " + symbolId);
        }
    }

    private void checkRegistered(int symbolId) {
        checkSymbol(symbolId);
        if (baseAssets[symbolId] < 0) {
            throw new IllegalArgumentException("symbol not registered: " + symbolId);
        }
    }
}