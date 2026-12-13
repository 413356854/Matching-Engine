package com.exchange.admin.store;

import com.exchange.admin.web.AdminDtos;
import java.util.List;
import java.util.Optional;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** JdbcClient implementation of all admin persistence ports. */
@Repository
public class JdbcAdminStores
        implements AdminStores.UserStore, AdminStores.ApiKeyStore,
                AdminStores.SymbolStore, AdminStores.AuditStore {

    private final JdbcClient jdbc;

    public JdbcAdminStores(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public List<AdminDtos.UserView> listUsers(int page, int size) {
        return jdbc.sql("SELECT id, username, display_name, status FROM sys_user "
                        + "ORDER BY id DESC LIMIT :size OFFSET :offset")
                .param("size", size)
                .param("offset", (long) page * size)
                .query((rs, rowNum) -> new AdminDtos.UserView(
                        rs.getLong("id"), rs.getString("username"),
                        rs.getString("display_name"), rs.getInt("status")))
                .list();
    }

    @Override
    public long countUsers() {
        return jdbc.sql("SELECT COUNT(*) FROM sys_user").query(Long.class).single();
    }

    @Override
    public Optional<AdminDtos.UserView> findUser(String username) {
        return jdbc.sql("SELECT id, username, display_name, status FROM sys_user WHERE username = :username")
                .param("username", username)
                .query((rs, rowNum) -> new AdminDtos.UserView(
                        rs.getLong("id"), rs.getString("username"),
                        rs.getString("display_name"), rs.getInt("status")))
                .optional();
    }

    @Override
    public AdminDtos.UserView createUser(String username, String passwordHash, String displayName) {
        try {
            jdbc.sql("INSERT INTO sys_user(username, password_hash, display_name) "
                            + "VALUES (:username, :passwordHash, :displayName)")
                    .param("username", username)
                    .param("passwordHash", passwordHash)
                    .param("displayName", displayName)
                    .update();
        } catch (DataIntegrityViolationException e) {
            throw new IllegalArgumentException("username already exists: " + username);
        }
        AdminDtos.UserView user = findUser(username).orElseThrow();
        appendAudit("user.create", username);
        return user;
    }

    @Override
    public AdminDtos.ApiKeyView create(
            long userId, String keyPrefix, String keyHash, String label, String permissions) {
        jdbc.sql("INSERT INTO api_key(user_id, key_prefix, key_hash, label, permissions) "
                        + "VALUES (:userId, :keyPrefix, :keyHash, :label, :permissions)")
                .param("userId", userId)
                .param("keyPrefix", keyPrefix)
                .param("keyHash", keyHash)
                .param("label", label)
                .param("permissions", permissions)
                .update();
        AdminDtos.ApiKeyView view = jdbc.sql("SELECT id, user_id, key_prefix, label, permissions, status "
                        + "FROM api_key WHERE key_prefix = :keyPrefix")
                .param("keyPrefix", keyPrefix)
                .query((rs, rowNum) -> new AdminDtos.ApiKeyView(
                        rs.getLong("id"), rs.getLong("user_id"), rs.getString("key_prefix"),
                        rs.getString("label"), rs.getString("permissions"), rs.getInt("status")))
                .single();
        appendAudit("api-key.create", keyPrefix);
        return view;
    }

    @Override
    public List<AdminDtos.ApiKeyView> listByUser(long userId, int page, int size) {
        return jdbc.sql("SELECT id, user_id, key_prefix, label, permissions, status FROM api_key "
                        + "WHERE user_id = :userId ORDER BY id DESC LIMIT :size OFFSET :offset")
                .param("userId", userId)
                .param("size", size)
                .param("offset", (long) page * size)
                .query((rs, rowNum) -> new AdminDtos.ApiKeyView(
                        rs.getLong("id"), rs.getLong("user_id"), rs.getString("key_prefix"),
                        rs.getString("label"), rs.getString("permissions"), rs.getInt("status")))
                .list();
    }

    @Override
    public long countByUser(long userId) {
        return jdbc.sql("SELECT COUNT(*) FROM api_key WHERE user_id = :userId")
                .param("userId", userId).query(Long.class).single();
    }

    @Override
    public boolean userExists(long userId) {
        return jdbc.sql("SELECT COUNT(*) FROM sys_user WHERE id = :id")
                .param("id", userId).query(Long.class).single() > 0L;
    }

    @Override
    public AdminDtos.SymbolView createSymbol(
            String symbol, String baseAsset, String quoteAsset,
            int priceScale, int qtyScale, long tickSize, long lotSize) {
        try {
            jdbc.sql("INSERT INTO exchange_symbol(symbol, base_asset, quote_asset, price_scale, qty_scale, "
                            + "tick_size, lot_size) VALUES (:symbol, :base, :quote, :priceScale, :qtyScale, "
                            + ":tickSize, :lotSize)")
                    .param("symbol", symbol)
                    .param("base", baseAsset)
                    .param("quote", quoteAsset)
                    .param("priceScale", priceScale)
                    .param("qtyScale", qtyScale)
                    .param("tickSize", tickSize)
                    .param("lotSize", lotSize)
                    .update();
        } catch (DataIntegrityViolationException e) {
            throw new IllegalArgumentException("symbol already exists: " + symbol);
        }
        AdminDtos.SymbolView symbolView = findBySymbol(symbol).orElseThrow();
        appendAudit("symbol.create", symbol);
        return symbolView;
    }

    @Override
    public List<AdminDtos.SymbolView> listSymbols(int page, int size) {
        return jdbc.sql("SELECT id, symbol, base_asset, quote_asset, price_scale, qty_scale, tick_size, "
                        + "lot_size, status FROM exchange_symbol ORDER BY id DESC LIMIT :size OFFSET :offset")
                .param("size", size)
                .param("offset", (long) page * size)
                .query((rs, rowNum) -> new AdminDtos.SymbolView(
                        rs.getLong("id"), rs.getString("symbol"), rs.getString("base_asset"),
                        rs.getString("quote_asset"), rs.getInt("price_scale"), rs.getInt("qty_scale"),
                        rs.getLong("tick_size"), rs.getLong("lot_size"), rs.getInt("status")))
                .list();
    }

    @Override
    public long countSymbols() {
        return jdbc.sql("SELECT COUNT(*) FROM exchange_symbol").query(Long.class).single();
    }

    @Override
    public Optional<AdminDtos.SymbolView> findBySymbol(String symbol) {
        return jdbc.sql("SELECT id, symbol, base_asset, quote_asset, price_scale, qty_scale, tick_size, "
                        + "lot_size, status FROM exchange_symbol WHERE symbol = :symbol")
                .param("symbol", symbol)
                .query((rs, rowNum) -> new AdminDtos.SymbolView(
                        rs.getLong("id"), rs.getString("symbol"), rs.getString("base_asset"),
                        rs.getString("quote_asset"), rs.getInt("price_scale"), rs.getInt("qty_scale"),
                        rs.getLong("tick_size"), rs.getLong("lot_size"), rs.getInt("status")))
                .optional();
    }

    @Override
    public List<AdminDtos.OrderAuditView> orders(int page, int size) {
        return jdbc.sql("SELECT order_id, client_order_id, account_id, symbol, side, price, quantity, "
                        + "filled_quantity, status, reject_reason FROM order_audit "
                        + "ORDER BY created_at DESC LIMIT :size OFFSET :offset")
                .param("size", size)
                .param("offset", (long) page * size)
                .query((rs, rowNum) -> new AdminDtos.OrderAuditView(
                        rs.getLong("order_id"), rs.getString("client_order_id"), rs.getLong("account_id"),
                        rs.getString("symbol"), rs.getInt("side"), rs.getLong("price"),
                        rs.getLong("quantity"), rs.getLong("filled_quantity"), rs.getString("status"),
                        rs.getString("reject_reason")))
                .list();
    }

    @Override
    public long orderCount() {
        return jdbc.sql("SELECT COUNT(*) FROM order_audit").query(Long.class).single();
    }

    @Override
    public List<AdminDtos.TradeAuditView> trades(int page, int size) {
        return jdbc.sql("SELECT trade_id, symbol, price, quantity, taker_order_id, maker_order_id, taker_side "
                        + "FROM trade_audit ORDER BY created_at DESC LIMIT :size OFFSET :offset")
                .param("size", size)
                .param("offset", (long) page * size)
                .query((rs, rowNum) -> new AdminDtos.TradeAuditView(
                        rs.getLong("trade_id"), rs.getString("symbol"), rs.getLong("price"),
                        rs.getLong("quantity"), rs.getLong("taker_order_id"),
                        rs.getLong("maker_order_id"), rs.getInt("taker_side")))
                .list();
    }

    @Override
    public long tradeCount() {
        return jdbc.sql("SELECT COUNT(*) FROM trade_audit").query(Long.class).single();
    }

    @Override
    public List<AdminDtos.AuditLogView> auditLogs(int page, int size) {
        return jdbc.sql("SELECT id, actor, action, target, detail, created_at FROM audit_log "
                        + "ORDER BY id DESC LIMIT :size OFFSET :offset")
                .param("size", size)
                .param("offset", (long) page * size)
                .query((rs, rowNum) -> new AdminDtos.AuditLogView(
                        rs.getLong("id"), rs.getString("actor"), rs.getString("action"),
                        rs.getString("target"), rs.getString("detail"), rs.getString("created_at")))
                .list();
    }

    @Override
    public long auditLogCount() {
        return jdbc.sql("SELECT COUNT(*) FROM audit_log").query(Long.class).single();
    }

    private void appendAudit(String action, String target) {
        jdbc.sql("INSERT INTO audit_log(actor, action, target) VALUES ('admin-api', :action, :target)")
                .param("action", action)
                .param("target", target)
                .update();
    }
}