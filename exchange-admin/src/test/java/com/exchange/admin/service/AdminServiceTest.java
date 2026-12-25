package com.exchange.admin.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.admin.rpc.AccountRpcPort;
import com.exchange.admin.rpc.AccountRpcUnavailableException;
import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;

class AdminServiceTest {

    private static final class FakeUserStore implements AdminStores.UserStore {
        final List<AdminDtos.UserView> users = new ArrayList<>();
        String storedHash;
        long nextId = 1L;

        @Override
        public List<AdminDtos.UserView> listUsers(int page, int size) {
            return users;
        }

        @Override
        public long countUsers() {
            return users.size();
        }

        @Override
        public Optional<AdminDtos.UserView> findUser(String username) {
            return users.stream().filter(user -> user.username().equals(username)).findFirst();
        }

        @Override
        public Optional<AdminDtos.UserView> findUserById(long userId) {
            return users.stream().filter(user -> user.id() == userId).findFirst();
        }

        @Override
        public Optional<AdminStores.UserCredential> findCredential(String username) {
            return findUser(username).map(user -> new AdminStores.UserCredential(
                    user.id(), user.username(), user.displayName(),
                    storedHash == null ? "" : storedHash, user.status()));
        }

        @Override
        public AdminDtos.UserView createUser(String username, String passwordHash, String displayName) {
            storedHash = passwordHash;
            AdminDtos.UserView view = new AdminDtos.UserView(nextId++, username, displayName, 1);
            users.add(view);
            return view;
        }

        @Override
        public void updatePassword(long userId, String passwordHash) {
            if (users.stream().noneMatch(user -> user.id() == userId)) {
                throw new IllegalArgumentException("user not found: " + userId);
            }
            storedHash = passwordHash;
        }
    }

    @Test
    void createsUserWithBcryptHashAndRejectsDuplicate() {
        FakeUserStore store = new FakeUserStore();
        AdminUserService service = new AdminUserService(store);
        AdminDtos.UserView created = service.create(
                new AdminDtos.CreateUserRequest("alice", "correct-horse", "Alice"));
        assertThat(created.username()).isEqualTo("alice");
        assertThat(store.storedHash).startsWith("$2");
        assertThat(new BCryptPasswordEncoder().matches("correct-horse", store.storedHash)).isTrue();
        assertThatThrownBy(() -> service.create(
                new AdminDtos.CreateUserRequest("alice", "other-password", null)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void resetPasswordRehashesAndRequiresExistingUser() {
        FakeUserStore store = new FakeUserStore();
        AdminUserService service = new AdminUserService(store);
        AdminDtos.UserView created = service.create(
                new AdminDtos.CreateUserRequest("alice", "correct-horse", "Alice"));

        AdminDtos.UserView updated = service.resetPassword(created.id(), "brand-new-password");

        assertThat(updated.id()).isEqualTo(created.id());
        assertThat(updated.username()).isEqualTo("alice");
        assertThat(store.storedHash).startsWith("$2");
        assertThat(new BCryptPasswordEncoder().matches("brand-new-password", store.storedHash)).isTrue();
        assertThat(new BCryptPasswordEncoder().matches("correct-horse", store.storedHash)).isFalse();
        assertThatThrownBy(() -> service.resetPassword(999L, "another-password"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void requireUserReturnsExistingAndRejectsMissing() {
        FakeUserStore store = new FakeUserStore();
        store.users.add(new AdminDtos.UserView(7L, "legacy", "Legacy", 1));
        AdminUserService service = new AdminUserService(store);

        assertThat(service.requireUser(7L).username()).isEqualTo("legacy");
        assertThatThrownBy(() -> service.requireUser(999L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void userListPaginationIsValidated() {
        AdminUserService service = new AdminUserService(new FakeUserStore());
        assertThatThrownBy(() -> service.list(-1, 20)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service.list(0, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThat(service.list(0, 20).items()).isEmpty();
    }

    private static final class FakeApiKeyStore implements AdminStores.ApiKeyStore {
        AdminDtos.ApiKeyView stored;
        String storedHash;

        @Override
        public AdminDtos.ApiKeyView create(
                long userId, String keyPrefix, String keyHash, String label, String permissions) {
            storedHash = keyHash;
            stored = new AdminDtos.ApiKeyView(1L, userId, keyPrefix, label, permissions, 1);
            return stored;
        }

        @Override
        public List<AdminDtos.ApiKeyView> listByUser(long userId, int page, int size) {
            return stored == null ? List.of() : List.of(stored);
        }

        @Override
        public long countByUser(long userId) {
            return stored == null ? 0 : 1;
        }

        @Override
        public boolean userExists(long userId) {
            return true;
        }
    }

    @Test
    void apiKeyIsReturnedOnceAndOnlyHashIsStored() {
        FakeApiKeyStore store = new FakeApiKeyStore();
        ApiKeyService service = new ApiKeyService(store);
        AdminDtos.ApiKeyCreated created = service.create(
                new AdminDtos.CreateApiKeyRequest(1L, "test", "trade:read"));
        assertThat(created.plaintextKey()).startsWith("mftp_");
        assertThat(created.keyPrefix()).hasSize(12);
        assertThat(store.storedHash).hasSize(64).isEqualTo(ApiKeyService.sha256(created.plaintextKey()));
        assertThat(store.stored.keyPrefix()).isEqualTo(created.keyPrefix());
    }

    private static final class FakeSymbolStore implements AdminStores.SymbolStore {
        final List<AdminDtos.SymbolView> symbols = new ArrayList<>();

        @Override
        public AdminDtos.SymbolView createSymbol(
                String symbol, String baseAsset, String quoteAsset,
                int priceScale, int qtyScale, long tickSize, long lotSize) {
            AdminDtos.SymbolView view = new AdminDtos.SymbolView(
                    1L, symbol, baseAsset, quoteAsset, priceScale, qtyScale, tickSize, lotSize, 1);
            symbols.add(view);
            return view;
        }

        @Override
        public List<AdminDtos.SymbolView> listSymbols(int page, int size) {
            return symbols;
        }

        @Override
        public long countSymbols() {
            return symbols.size();
        }

        @Override
        public Optional<AdminDtos.SymbolView> findBySymbol(String symbol) {
            return symbols.stream().filter(view -> view.symbol().equals(symbol)).findFirst();
        }
    }

    @Test
    void symbolValidationAcceptsPairAndRejectsBadSymbol() {
        SymbolService service = new SymbolService(new FakeSymbolStore());
        AdminDtos.SymbolView view = service.create(new AdminDtos.CreateSymbolRequest(
                "BTC-USDT", "btc", "usdt", 2, 8, 1, 1));
        assertThat(view.baseAsset()).isEqualTo("BTC");
        assertThat(view.quoteAsset()).isEqualTo("USDT");
        AdminDtos.SymbolView eth = service.create(new AdminDtos.CreateSymbolRequest(
                "eth/usdt", "ETH", "USDT", 2, 8, 1, 1));
        assertThat(eth.symbol()).isEqualTo("ETH-USDT");
        assertThatThrownBy(() -> service.create(new AdminDtos.CreateSymbolRequest(
                "btc_usdt", "BTC", "USDT", 2, 8, 1, 1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static final class FakeDepositStore implements AdminStores.DepositStore {
        final List<AdminDtos.DepositView> deposits = new ArrayList<>();

        @Override
        public AdminDtos.DepositView insert(
                long userId, int accountId, String depositType, String requestId, long amount) {
            AdminDtos.DepositView view = new AdminDtos.DepositView(
                    deposits.size() + 1L, userId, accountId, depositType, amount, "PENDING", null,
                    requestId, "2026-12-13 21:00:00");
            deposits.add(view);
            return view;
        }

        @Override
        public void markApplied(long depositId, long availableAfter) {
            update(depositId, "APPLIED", availableAfter);
        }

        @Override
        public void markFailed(long depositId, String reason) {
            update(depositId, "FAILED", null);
        }

        @Override
        public Optional<AdminDtos.DepositView> findByRequestId(String requestId) {
            return deposits.stream().filter(d -> d.requestId().equals(requestId)).findFirst();
        }

        @Override
        public List<AdminDtos.DepositView> listDeposits(long userId, int page, int size) {
            return deposits.stream().filter(d -> d.userId() == userId).toList();
        }

        @Override
        public long countDeposits(long userId) {
            return deposits.stream().filter(d -> d.userId() == userId).count();
        }

        private void update(long depositId, String status, Long availableAfter) {
            for (int i = 0; i < deposits.size(); i++) {
                AdminDtos.DepositView deposit = deposits.get(i);
                if (deposit.depositId() == depositId) {
                    deposits.set(i, new AdminDtos.DepositView(
                            deposit.depositId(), deposit.userId(), deposit.accountId(),
                            deposit.depositType(), deposit.amount(), status, availableAfter,
                            deposit.requestId(), deposit.createdAt()));
                }
            }
        }
    }

    private static final class FakeAccountRpc implements AccountRpcPort {
        byte result = AccountRpcPort.RESULT_OK;
        int accountId = 1;
        long available = 1_000_000L;
        boolean unavailable;
        int calls;

        @Override
        public DepositAck deposit(long userId, int accountId, long amount) {
            calls++;
            if (unavailable) {
                throw new AccountRpcUnavailableException("account service down");
            }
            return new DepositAck(result, accountId, available);
        }
    }

    private record Fixture(AdminUserService users, DepositService deposits,
                           FakeDepositStore depositStore, FakeAccountRpc rpc, FakeUserStore userStore) {
    }

    private static Fixture fixture() {
        FakeUserStore userStore = new FakeUserStore();
        FakeDepositStore depositStore = new FakeDepositStore();
        FakeAccountRpc rpc = new FakeAccountRpc();
        AdminUserService userService = new AdminUserService(userStore);
        return new Fixture(
                userService, new DepositService(userService, depositStore, rpc), depositStore, rpc, userStore);
    }

    @Test
    void depositCreditsAccountAndMarksApplied() {
        Fixture fixture = fixture();
        AdminDtos.UserView user = fixture.users().create(
                new AdminDtos.CreateUserRequest("bob", "correct-horse", "Bob"));

        AdminDtos.DepositView view = fixture.deposits().deposit(
                user.id(), new AdminDtos.CreateDepositRequest(1, 1_000_000L, "req-1"));

        assertThat(view.accountId()).isEqualTo(1);
        assertThat(view.depositType()).isEqualTo(AdminDtos.DEPOSIT_TYPE_SYSTEM_RECHARGE);
        assertThat(view.status()).isEqualTo("APPLIED");
        assertThat(view.availableAfter()).isEqualTo(1_000_000L);
        assertThat(fixture.rpc().calls).isEqualTo(1);
    }

    @Test
    void depositIsIdempotentByRequestId() {
        Fixture fixture = fixture();
        AdminDtos.UserView user = fixture.users().create(
                new AdminDtos.CreateUserRequest("carol", "correct-horse", "Carol"));

        fixture.deposits().deposit(user.id(), new AdminDtos.CreateDepositRequest(1, 500L, "req-2"));
        AdminDtos.DepositView replay = fixture.deposits().deposit(
                user.id(), new AdminDtos.CreateDepositRequest(1, 500L, "req-2"));

        assertThat(fixture.rpc().calls).isEqualTo(1);
        assertThat(fixture.depositStore().deposits).hasSize(1);
        assertThat(replay.status()).isEqualTo("APPLIED");
    }

    @Test
    void rejectedAndUnavailableDepositsAreMarkedFailed() {
        Fixture fixture = fixture();
        AdminDtos.UserView user = fixture.users().create(
                new AdminDtos.CreateUserRequest("dave", "correct-horse", "Dave"));
        fixture.rpc().result = 4;
        assertThatThrownBy(() -> fixture.deposits().deposit(
                user.id(), new AdminDtos.CreateDepositRequest(2, 100L, "req-3")))
                .isInstanceOf(IllegalArgumentException.class);

        fixture.rpc().unavailable = true;
        assertThatThrownBy(() -> fixture.deposits().deposit(
                user.id(), new AdminDtos.CreateDepositRequest(1, 100L, "req-4")))
                .isInstanceOf(AccountRpcUnavailableException.class);

        assertThat(fixture.depositStore().deposits)
                .extracting(AdminDtos.DepositView::status)
                .containsExactly("FAILED", "FAILED");
    }

    @Test
    void depositRejectsBadAccountAndAmount() {
        Fixture fixture = fixture();
        AdminDtos.UserView user = fixture.users().create(
                new AdminDtos.CreateUserRequest("erin", "correct-horse", "Erin"));
        assertThatThrownBy(() -> fixture.deposits().deposit(
                user.id(), new AdminDtos.CreateDepositRequest(-1, 1L, null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> fixture.deposits().deposit(
                user.id(), new AdminDtos.CreateDepositRequest(1, 0L, null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(fixture.rpc().calls).isZero();
    }
}
