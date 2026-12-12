package com.exchange.admin.store;

import com.exchange.admin.web.AdminDtos;
import java.util.List;
import java.util.Optional;

/** Persistence ports for the admin service (JDBC implementation in phase 6). */
public final class AdminStores {

    private AdminStores() {
    }

    public interface UserStore {
        List<AdminDtos.UserView> listUsers(int page, int size);

        long countUsers();

        Optional<AdminDtos.UserView> findUser(String username);

        AdminDtos.UserView createUser(String username, String passwordHash, String displayName);
    }

    public interface ApiKeyStore {
        AdminDtos.ApiKeyView create(
                long userId, String keyPrefix, String keyHash, String label, String permissions);

        List<AdminDtos.ApiKeyView> listByUser(long userId, int page, int size);

        long countByUser(long userId);

        boolean userExists(long userId);
    }

    public interface SymbolStore {
        AdminDtos.SymbolView createSymbol(
                String symbol,
                String baseAsset,
                String quoteAsset,
                int priceScale,
                int qtyScale,
                long tickSize,
                long lotSize);

        List<AdminDtos.SymbolView> listSymbols(int page, int size);

        long countSymbols();

        Optional<AdminDtos.SymbolView> findBySymbol(String symbol);
    }

    public interface AuditStore {
        List<AdminDtos.OrderAuditView> orders(int page, int size);

        long orderCount();

        List<AdminDtos.TradeAuditView> trades(int page, int size);

        long tradeCount();

        List<AdminDtos.AuditLogView> auditLogs(int page, int size);

        long auditLogCount();
    }
}