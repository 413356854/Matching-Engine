package com.exchange.admin.store;

import com.exchange.admin.web.AdminDtos;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** JdbcClient implementation of all admin persistence ports. */
@Repository
public class JdbcAdminStores
        implements AdminStores.UserStore, AdminStores.CurrencyStore, AdminStores.ApiKeyStore,
                AdminStores.DepositStore, AdminStores.SymbolStore, AdminStores.AuditStore,
                AdminStores.BackupStore {

    private static final String BACKUP_COLUMNS =
            "module, slot, backup_path, wal_file, wal_file_index, wal_sequence";

    private static final String USER_COLUMNS = "id, username, display_name, status";
    private static final String DEPOSIT_COLUMNS = "deposit_id, user_id, account_id, deposit_type, "
            + "amount, status, available_after, request_id, created_at";

    private final JdbcClient jdbc;

    public JdbcAdminStores(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public List<AdminDtos.UserView> listUsers(int page, int size) {
        return jdbc.sql("SELECT " + USER_COLUMNS + " FROM sys_user "
                        + "ORDER BY id DESC LIMIT :size OFFSET :offset")
                .param("size", size)
                .param("offset", (long) page * size)
                .query((rs, rowNum) -> userView(rs))
                .list();
    }

    @Override
    public long countUsers() {
        return jdbc.sql("SELECT COUNT(*) FROM sys_user").query(Long.class).single();
    }

    @Override
    public Optional<AdminDtos.UserView> findUser(String username) {
        return jdbc.sql("SELECT " + USER_COLUMNS + " FROM sys_user WHERE username = :username")
                .param("username", username)
                .query((rs, rowNum) -> userView(rs))
                .optional();
    }

    @Override
    public Optional<AdminDtos.UserView> findUserById(long userId) {
        return jdbc.sql("SELECT " + USER_COLUMNS + " FROM sys_user WHERE id = :id")
                .param("id", userId)
                .query((rs, rowNum) -> userView(rs))
                .optional();
    }

    @Override
    public Optional<AdminStores.UserCredential> findCredential(String username) {
        return jdbc.sql("SELECT id, username, display_name, password_hash, status "
                        + "FROM sys_user WHERE username = :username")
                .param("username", username)
                .query((rs, rowNum) -> new AdminStores.UserCredential(
                        rs.getLong("id"),
                        rs.getString("username"),
                        rs.getString("display_name"),
                        rs.getString("password_hash"),
                        rs.getInt("status")))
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
    public void updatePassword(long userId, String passwordHash) {
        int updated = jdbc.sql("UPDATE sys_user SET password_hash = :passwordHash WHERE id = :id")
                .param("passwordHash", passwordHash)
                .param("id", userId)
                .update();
        if (updated == 0) {
            throw new IllegalArgumentException("user not found: " + userId);
        }
        appendAudit("user.reset_password", String.valueOf(userId));
    }

    private static final String CURRENCY_COLUMNS =
            "id, code, name, scale, raw_scale, status, sort_order";

    @Override
    public List<AdminDtos.CurrencyView> listCurrencies() {
        return jdbc.sql("SELECT " + CURRENCY_COLUMNS + " FROM exchange_currency "
                        + "ORDER BY sort_order, id")
                .query((rs, rowNum) -> currencyView(rs))
                .list();
    }

    @Override
    public Optional<AdminDtos.CurrencyView> findCurrencyById(int currencyId) {
        return jdbc.sql("SELECT " + CURRENCY_COLUMNS + " FROM exchange_currency WHERE id = :id")
                .param("id", currencyId)
                .query((rs, rowNum) -> currencyView(rs))
                .optional();
    }

    @Override
    public AdminDtos.DepositView insert(
            long userId, int accountId, String depositType, String requestId, long amount) {
        try {
            jdbc.sql("INSERT INTO account_deposit(request_id, user_id, account_id, deposit_type, "
                            + "amount, status) "
                            + "VALUES (:requestId, :userId, :accountId, :depositType, :amount, 'PENDING')")
                    .param("requestId", requestId)
                    .param("userId", userId)
                    .param("accountId", accountId)
                    .param("depositType", depositType)
                    .param("amount", amount)
                    .update();
        } catch (DataIntegrityViolationException e) {
            // 幂等：并发重试同一 requestId 时返回已存在的那条记录
            return findByRequestId(requestId).orElseThrow(() -> e);
        }
        AdminDtos.DepositView deposit = findByRequestId(requestId).orElseThrow();
        appendAudit("deposit.create", requestId);
        return deposit;
    }

    @Override
    public void markApplied(long depositId, long availableAfter) {
        jdbc.sql("UPDATE account_deposit SET status = 'APPLIED', "
                        + "available_after = :availableAfter, failure_reason = NULL "
                        + "WHERE deposit_id = :depositId")
                .param("availableAfter", availableAfter)
                .param("depositId", depositId)
                .update();
    }

    @Override
    public void markFailed(long depositId, String reason) {
        jdbc.sql("UPDATE account_deposit SET status = 'FAILED', failure_reason = :reason "
                        + "WHERE deposit_id = :depositId")
                .param("reason", reason == null ? "" : reason)
                .param("depositId", depositId)
                .update();
    }

    @Override
    public Optional<AdminDtos.DepositView> findByRequestId(String requestId) {
        return jdbc.sql("SELECT " + DEPOSIT_COLUMNS + " FROM account_deposit WHERE request_id = :requestId")
                .param("requestId", requestId)
                .query((rs, rowNum) -> depositView(rs))
                .optional();
    }

    @Override
    public List<AdminDtos.DepositView> listDeposits(long userId, int page, int size) {
        return jdbc.sql("SELECT " + DEPOSIT_COLUMNS + " FROM account_deposit WHERE user_id = :userId "
                        + "ORDER BY deposit_id DESC LIMIT :size OFFSET :offset")
                .param("userId", userId)
                .param("size", size)
                .param("offset", (long) page * size)
                .query((rs, rowNum) -> depositView(rs))
                .list();
    }

    @Override
    public long countDeposits(long userId) {
        return jdbc.sql("SELECT COUNT(*) FROM account_deposit WHERE user_id = :userId")
                .param("userId", userId).query(Long.class).single();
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
                        + "lot_size, status FROM exchange_symbol ORDER BY id LIMIT :size OFFSET :offset")
                .param("size", size)
                .param("offset", (long) page * size)
                .query((rs, rowNum) -> symbolView(rs))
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
                .query((rs, rowNum) -> symbolView(rs))
                .optional();
    }

    @Override
    public Optional<AdminDtos.SymbolView> findById(long symbolId) {
        return jdbc.sql("SELECT id, symbol, base_asset, quote_asset, price_scale, qty_scale, tick_size, "
                        + "lot_size, status FROM exchange_symbol WHERE id = :id")
                .param("id", symbolId)
                .query((rs, rowNum) -> symbolView(rs))
                .optional();
    }

    @Override
    public List<AdminDtos.OrderAuditView> orders(int page, int size) {
        return jdbc.sql("SELECT order_id, client_order_id, user_id, symbol, side, price, quantity, "
                        + "filled_quantity, status, reject_reason FROM order_audit "
                        + "ORDER BY created_at DESC LIMIT :size OFFSET :offset")
                .param("size", size)
                .param("offset", (long) page * size)
                .query((rs, rowNum) -> new AdminDtos.OrderAuditView(
                        rs.getLong("order_id"), rs.getString("client_order_id"), rs.getLong("user_id"),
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

    // ------------------------------------------------------------------
    // Order/Account 备份模式内存回放记录
    // ------------------------------------------------------------------

    @Override
    public Optional<BackupRecord> findLatest(BackupModule module, int slot) {
        return jdbc.sql("SELECT " + BACKUP_COLUMNS + " FROM exchange_backup_record "
                        + "WHERE module = :module AND slot = :slot "
                        + "ORDER BY wal_sequence DESC LIMIT 1")
                .param("module", module.code())
                .param("slot", slot)
                .query((rs, rowNum) -> backupRecord(rs))
                .optional();
    }

    @Override
    public List<BackupRecord> list(
            BackupModule module,
            int slot,
            long afterSequence,
            Long toSequence,
            int limit) {
        if (toSequence == null) {
            return jdbc.sql("SELECT " + BACKUP_COLUMNS + " FROM exchange_backup_record "
                            + "WHERE module = :module AND slot = :slot "
                            + "AND wal_sequence > :afterSequence "
                            + "ORDER BY wal_sequence ASC LIMIT :limit")
                    .param("module", module.code())
                    .param("slot", slot)
                    .param("afterSequence", afterSequence)
                    .param("limit", limit)
                    .query((rs, rowNum) -> backupRecord(rs))
                    .list();
        }
        return jdbc.sql("SELECT " + BACKUP_COLUMNS + " FROM exchange_backup_record "
                        + "WHERE module = :module AND slot = :slot "
                        + "AND wal_sequence > :afterSequence AND wal_sequence <= :toSequence "
                        + "ORDER BY wal_sequence ASC LIMIT :limit")
                .param("module", module.code())
                .param("slot", slot)
                .param("afterSequence", afterSequence)
                .param("toSequence", toSequence)
                .param("limit", limit)
                .query((rs, rowNum) -> backupRecord(rs))
                .list();
    }

    @Override
    public Optional<BackupRecord> findBySequence(
            BackupModule module, int slot, long walSequence) {
        return jdbc.sql("SELECT " + BACKUP_COLUMNS + " FROM exchange_backup_record "
                        + "WHERE module = :module AND slot = :slot "
                        + "AND wal_sequence = :walSequence")
                .param("module", module.code())
                .param("slot", slot)
                .param("walSequence", walSequence)
                .query((rs, rowNum) -> backupRecord(rs))
                .optional();
    }

    @Override
    public void insert(BackupRecord record) {
        try {
            jdbc.sql("INSERT INTO exchange_backup_record(module, slot, backup_path, wal_file, "
                            + "wal_file_index, wal_sequence) "
                            + "VALUES (:module, :slot, :backupPath, :walFile, :walFileIndex, "
                            + ":walSequence)")
                    .param("module", record.module().code())
                    .param("slot", record.slot())
                    .param("backupPath", record.backupPath())
                    .param("walFile", record.walFile())
                    .param("walFileIndex", record.walFileIndex())
                    .param("walSequence", record.walSequence())
                    .update();
        } catch (DataIntegrityViolationException e) {
            throw new IllegalStateException(
                    "备份记录保存冲突: module=" + record.module().code()
                            + " slot=" + record.slot()
                            + " sequence=" + record.walSequence(), e);
        }
    }

    private static BackupRecord backupRecord(ResultSet rs) throws SQLException {
        return new BackupRecord(
                BackupModule.of(rs.getString("module")),
                rs.getInt("slot"),
                rs.getString("backup_path"),
                rs.getString("wal_file"),
                rs.getLong("wal_file_index"),
                rs.getLong("wal_sequence"));
    }

    private static AdminDtos.UserView userView(ResultSet rs) throws SQLException {
        return new AdminDtos.UserView(
                rs.getLong("id"), rs.getString("username"), rs.getString("display_name"),
                rs.getInt("status"));
    }

    private static AdminDtos.CurrencyView currencyView(ResultSet rs) throws SQLException {
        return new AdminDtos.CurrencyView(
                rs.getInt("id"), rs.getString("code"), rs.getString("name"),
                rs.getInt("scale"), rs.getInt("raw_scale"), rs.getInt("status"),
                rs.getInt("sort_order"));
    }

    private static AdminDtos.DepositView depositView(ResultSet rs) throws SQLException {
        return new AdminDtos.DepositView(
                rs.getLong("deposit_id"), rs.getLong("user_id"), rs.getInt("account_id"),
                rs.getString("deposit_type"), rs.getLong("amount"), rs.getString("status"),
                rs.getObject("available_after", Long.class),
                rs.getString("request_id"), rs.getString("created_at"));
    }

    private static AdminDtos.SymbolView symbolView(ResultSet rs) throws SQLException {
        return new AdminDtos.SymbolView(
                rs.getLong("id"), rs.getString("symbol"), rs.getString("base_asset"),
                rs.getString("quote_asset"), rs.getInt("price_scale"), rs.getInt("qty_scale"),
                rs.getLong("tick_size"), rs.getLong("lot_size"), rs.getInt("status"));
    }

    private void appendAudit(String action, String target) {
        jdbc.sql("INSERT INTO audit_log(actor, action, target) VALUES ('admin-api', :action, :target)")
                .param("action", action)
                .param("target", target)
                .update();
    }
}
