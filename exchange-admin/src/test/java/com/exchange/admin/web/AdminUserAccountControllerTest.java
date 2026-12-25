package com.exchange.admin.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.exchange.admin.rpc.AccountBalancePort;
import com.exchange.admin.rpc.AccountBalanceUnavailableException;
import com.exchange.admin.service.UserAccountService;
import com.exchange.admin.store.AdminStores;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class AdminUserAccountControllerTest {

    private static final List<AdminDtos.CurrencyView> CURRENCIES = List.of(
            new AdminDtos.CurrencyView(0, "BTC", "比特币", 8, 8, 1, 1),
            new AdminDtos.CurrencyView(1, "USDT", "泰达币", 2, 10, 1, 2),
            new AdminDtos.CurrencyView(2, "ETH", "以太坊", 8, 8, 1, 3));

    private static final class UserStore implements AdminStores.UserStore {
        final List<AdminDtos.UserView> users = new ArrayList<>();

        UserStore() {
            users.add(new AdminDtos.UserView(101L, "alice", "Alice", 1));
            users.add(new AdminDtos.UserView(102L, "bob", null, 1));
            users.add(new AdminDtos.UserView(1010L, "carol", "Carol", 0));
        }

        @Override
        public List<AdminDtos.UserView> listUsers(int page, int size) {
            int from = Math.min(users.size(), page * size);
            int to = Math.min(users.size(), from + size);
            return users.subList(from, to);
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
            return Optional.empty();
        }

        @Override
        public AdminDtos.UserView createUser(String username, String passwordHash, String displayName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void updatePassword(long userId, String passwordHash) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class CurrencyStore implements AdminStores.CurrencyStore {
        @Override
        public List<AdminDtos.CurrencyView> listCurrencies() {
            return CURRENCIES;
        }

        @Override
        public Optional<AdminDtos.CurrencyView> findCurrencyById(int currencyId) {
            return CURRENCIES.stream().filter(currency -> currency.id() == currencyId).findFirst();
        }
    }

    private static final class BalancePort implements AccountBalancePort {
        final Map<Long, List<Balance>> balances = new HashMap<>();
        final List<Long> calls = new ArrayList<>();
        RuntimeException failure;

        BalancePort() {
            balances.put(101L, List.of(
                    new Balance("BTC", 0L, 0L),
                    new Balance("USDT", 1_000_000L, 250_000L),
                    new Balance("ETH", 0L, 0L)));
            balances.put(102L, List.of(
                    new Balance("BTC", 10L, 0L),
                    new Balance("USDT", 500L, 0L),
                    new Balance("ETH", 0L, 0L)));
            balances.put(1010L, List.of(
                    new Balance("BTC", 0L, 0L),
                    new Balance("USDT", 0L, 0L),
                    new Balance("ETH", 7L, 3L)));
        }

        @Override
        public List<Balance> balances(long userId) {
            calls.add(userId);
            if (failure != null) {
                throw failure;
            }
            return balances.getOrDefault(userId, List.of());
        }
    }

    private static MockMvc mockMvc(BalancePort port) {
        UserAccountService service = new UserAccountService(
                new UserStore(), new CurrencyStore(), port);
        return MockMvcBuilders.standaloneSetup(new AdminUserAccountController(service))
                .setControllerAdvice(new ApiExceptionHandler())
                .build();
    }

    @Test
    void listsCurrencyOptionsFromExchangeCurrency() throws Exception {
        mockMvc(new BalancePort()).perform(get("/api/admin/user-accounts/currencies"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(3))
                .andExpect(jsonPath("$[0].id").value(0))
                .andExpect(jsonPath("$[0].code").value("BTC"))
                .andExpect(jsonPath("$[0].name").value("比特币"))
                .andExpect(jsonPath("$[0].rawScale").value(8))
                .andExpect(jsonPath("$[1].id").value(1))
                .andExpect(jsonPath("$[1].code").value("USDT"))
                .andExpect(jsonPath("$[1].rawScale").value(10))
                .andExpect(jsonPath("$[2].code").value("ETH"));
    }

    @Test
    void listsUsersWithBalancesForRequiredCurrency() throws Exception {
        BalancePort port = new BalancePort();
        MockMvc mvc = mockMvc(port);

        mvc.perform(get("/api/admin/user-accounts")
                        .param("currencyId", "1")
                        .param("page", "0")
                        .param("size", "20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.currencyId").value(1))
                .andExpect(jsonPath("$.currencyCode").value("USDT"))
                .andExpect(jsonPath("$.currencyName").value("泰达币"))
                .andExpect(jsonPath("$.balancesAvailable").value(true))
                .andExpect(jsonPath("$.total").value(3))
                .andExpect(jsonPath("$.items[0].userId").value(101))
                .andExpect(jsonPath("$.items[0].username").value("alice"))
                .andExpect(jsonPath("$.items[0].currencyCode").value("USDT"))
                .andExpect(jsonPath("$.items[0].available").value(1_000_000))
                .andExpect(jsonPath("$.items[0].frozen").value(250_000))
                .andExpect(jsonPath("$.items[0].total").value(1_250_000))
                .andExpect(jsonPath("$.items[1].userId").value(102))
                .andExpect(jsonPath("$.items[1].available").value(500))
                .andExpect(jsonPath("$.items[2].userId").value(1010))
                .andExpect(jsonPath("$.items[2].available").value(0));
        assertThat(port.calls).containsExactly(101L, 102L, 1010L);

        port.calls.clear();
        mvc.perform(get("/api/admin/user-accounts").param("currencyId", "2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.currencyCode").value("ETH"))
                .andExpect(jsonPath("$.items[2].userId").value(1010))
                .andExpect(jsonPath("$.items[2].available").value(7))
                .andExpect(jsonPath("$.items[2].frozen").value(3))
                .andExpect(jsonPath("$.items[2].total").value(10));
    }

    @Test
    void searchesUserByExactUserIdOnly() throws Exception {
        BalancePort port = new BalancePort();
        MockMvc mvc = mockMvc(port);

        mvc.perform(get("/api/admin/user-accounts")
                        .param("currencyId", "1")
                        .param("userId", "101"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total").value(1))
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].userId").value(101))
                .andExpect(jsonPath("$.items[0].username").value("alice"))
                .andExpect(jsonPath("$.items[0].available").value(1_000_000));
        assertThat(port.calls).containsExactly(101L);

        // 精准匹配：101 不会匹配 1010，不存在的 userId 返回空列表而非模糊结果。
        mvc.perform(get("/api/admin/user-accounts")
                        .param("currencyId", "1")
                        .param("userId", "1010"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total").value(1))
                .andExpect(jsonPath("$.items[0].userId").value(1010));
        mvc.perform(get("/api/admin/user-accounts")
                        .param("currencyId", "1")
                        .param("userId", "999"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total").value(0))
                .andExpect(jsonPath("$.items.length()").value(0));
    }

    @Test
    void paginatesUsersWhenNoUserIdFilter() throws Exception {
        MockMvc mvc = mockMvc(new BalancePort());
        mvc.perform(get("/api/admin/user-accounts")
                        .param("currencyId", "1")
                        .param("page", "1")
                        .param("size", "2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.page").value(1))
                .andExpect(jsonPath("$.size").value(2))
                .andExpect(jsonPath("$.total").value(3))
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].userId").value(1010));
    }

    @Test
    void requiresValidCurrencyIdAndPageParams() throws Exception {
        MockMvc mvc = mockMvc(new BalancePort());
        // 币种条件必选：缺少 currencyId 返回 400。
        mvc.perform(get("/api/admin/user-accounts"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/admin/user-accounts").param("currencyId", "99"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/admin/user-accounts").param("currencyId", "1").param("userId", "0"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/admin/user-accounts").param("currencyId", "1").param("size", "0"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void degradesToUserListWhenAccountServiceUnavailable() throws Exception {
        BalancePort port = new BalancePort();
        port.failure = new AccountBalanceUnavailableException("账户服务不可达");
        MockMvc mvc = mockMvc(port);

        mvc.perform(get("/api/admin/user-accounts").param("currencyId", "1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.balancesAvailable").value(false))
                .andExpect(jsonPath("$.balancesError").value("账户服务不可达"))
                .andExpect(jsonPath("$.total").value(3))
                .andExpect(jsonPath("$.items.length()").value(3))
                .andExpect(jsonPath("$.items[0].userId").value(101))
                .andExpect(jsonPath("$.items[0].available").doesNotExist())
                .andExpect(jsonPath("$.items[0].frozen").doesNotExist())
                .andExpect(jsonPath("$.items[0].total").doesNotExist());
        // 失败后短路，不再对同页后续用户重复触发超时。
        assertThat(port.calls).containsExactly(101L);
    }
}
