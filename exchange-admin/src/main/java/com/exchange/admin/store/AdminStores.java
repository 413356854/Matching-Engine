package com.exchange.admin.store;

import com.exchange.admin.web.AdminDtos;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import java.util.List;
import java.util.Optional;

/** Persistence ports for the admin service (JDBC implementation in phase 6). */
public final class AdminStores {

    private AdminStores() {
    }

    /** 登录校验所需的用户凭据（含 BCrypt 哈希，仅内部使用，不对外返回）。 */
    public record UserCredential(
            long id,
            String username,
            String displayName,
            String passwordHash,
            int status) {
    }

    public interface UserStore {
        List<AdminDtos.UserView> listUsers(int page, int size);

        long countUsers();

        Optional<AdminDtos.UserView> findUser(String username);

        Optional<AdminDtos.UserView> findUserById(long userId);

        /** 按用户名读取密码哈希与状态，用于登录校验。 */
        Optional<UserCredential> findCredential(String username);

        AdminDtos.UserView createUser(String username, String passwordHash, String displayName);

        /** 重置密码：把 BCrypt 哈希写回 sys_user.password_hash。 */
        void updatePassword(long userId, String passwordHash);
    }

    /** 币种选项集（exchange_currency），id 即币种账户 accountId。 */
    public interface CurrencyStore {
        List<AdminDtos.CurrencyView> listCurrencies();

        Optional<AdminDtos.CurrencyView> findCurrencyById(int currencyId);
    }

    public interface DepositStore {
        AdminDtos.DepositView insert(
                long userId, int accountId, String depositType, String requestId, long amount);

        void markApplied(long depositId, long availableAfter);

        void markFailed(long depositId, String reason);

        Optional<AdminDtos.DepositView> findByRequestId(String requestId);

        List<AdminDtos.DepositView> listDeposits(long userId, int page, int size);

        long countDeposits(long userId);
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

        default Optional<AdminDtos.SymbolView> findById(long symbolId) {
            return Optional.empty();
        }
    }

    public interface AuditStore {
        List<AdminDtos.OrderAuditView> orders(int page, int size);

        long orderCount();

        List<AdminDtos.TradeAuditView> trades(int page, int size);

        long tradeCount();

        List<AdminDtos.AuditLogView> auditLogs(int page, int size);

        long auditLogCount();
    }

    /** Order/Account 备份模式内存记录备份文件路径（exchange_backup_record）。 */
    public interface BackupStore {

        Optional<BackupRecord> findLatest(BackupModule module, int slot);

        List<BackupRecord> list(
                BackupModule module,
                int slot,
                long afterSequence,
                Long toSequence,
                int limit);

        Optional<BackupRecord> findBySequence(
                BackupModule module, int slot, long walSequence);

        void insert(BackupRecord record);
    }
}
