package com.exchange.admin.service;

import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import java.util.Locale;
import java.util.regex.Pattern;
import org.springframework.stereotype.Service;

@Service
public class SymbolService {

    private static final Pattern SYMBOL = Pattern.compile("[A-Z0-9]{2,16}-[A-Z0-9]{2,16}");

    private final AdminStores.SymbolStore symbolStore;

    public SymbolService(AdminStores.SymbolStore symbolStore) {
        this.symbolStore = symbolStore;
    }

    public AdminDtos.PageResponse<AdminDtos.SymbolView> list(int page, int size) {
        AdminUserService.validatePage(page, size);
        return new AdminDtos.PageResponse<>(
                symbolStore.listSymbols(page, size), page, size, symbolStore.countSymbols());
    }

    public AdminDtos.SymbolView create(AdminDtos.CreateSymbolRequest request) {
        String symbol = normalizeSymbol(request.symbol());
        if (!SYMBOL.matcher(symbol).matches()) {
            throw new IllegalArgumentException("invalid symbol (expected BASE-QUOTE): " + request.symbol());
        }
        String baseAsset = request.baseAsset().trim().toUpperCase(Locale.ROOT);
        String quoteAsset = request.quoteAsset().trim().toUpperCase(Locale.ROOT);
        if (baseAsset.equals(quoteAsset)) {
            throw new IllegalArgumentException("base and quote asset must differ");
        }
        if (symbolStore.findBySymbol(symbol).isPresent()) {
            throw new IllegalArgumentException("symbol already exists: " + symbol);
        }
        return symbolStore.createSymbol(
                symbol,
                baseAsset,
                quoteAsset,
                request.priceScale(),
                request.qtyScale(),
                request.tickSize(),
                request.lotSize());
    }

    /** 归一化交易对：大小写不敏感，{@code /} 统一为 {@code -}（btc/usdt -> BTC-USDT）。 */
    static String normalizeSymbol(String raw) {
        if (raw == null) {
            return "";
        }
        return raw.trim().toUpperCase(Locale.ROOT).replace('/', '-');
    }
}
