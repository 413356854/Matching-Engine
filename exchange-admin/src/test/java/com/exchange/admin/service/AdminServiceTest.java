package com.exchange.admin.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import java.util.ArrayList;
import java.util.List;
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
        public AdminDtos.UserView createUser(String username, String passwordHash, String displayName) {
            storedHash = passwordHash;
            AdminDtos.UserView view = new AdminDtos.UserView(nextId++, username, displayName, 1);
            users.add(view);
            return view;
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
        assertThatThrownBy(() -> service.create(new AdminDtos.CreateSymbolRequest(
                "btc_usdt", "BTC", "USDT", 2, 8, 1, 1)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}