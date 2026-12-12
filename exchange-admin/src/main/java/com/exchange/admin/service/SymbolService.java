package com.exchange.admin.service;

import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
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
        String symbol = request.symbol().trim();
        if (!SYMBOL.matcher(symbol).matches()) {
            throw new IllegalArgumentException("invalid symbol (expected BASE-QUOTE): " + symbol);
        }
        if (request.baseAsset().equalsIgnoreCase(request.quoteAsset())) {
            throw new IllegalArgumentException("base and quote asset must differ");
        }
        if (symbolStore.findBySymbol(symbol).isPresent()) {
            throw new IllegalArgumentException("symbol already exists: " + symbol);
        }
        return symbolStore.createSymbol(
                symbol,
                request.baseAsset().trim().toUpperCase(),
                request.quoteAsset().trim().toUpperCase(),
                request.priceScale(),
                request.qtyScale(),
                request.tickSize(),
                request.lotSize());
    }
}