package com.exchange.admin.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.exchange.admin.service.AdminUserService;
import com.exchange.admin.service.ApiKeyService;
import com.exchange.admin.service.AuditQueryService;
import com.exchange.admin.service.ShadowStatusService;
import com.exchange.admin.service.SymbolService;
import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class AdminControllerTest {

    private static final class UserStore implements AdminStores.UserStore {
        final List<AdminDtos.UserView> users = new ArrayList<>();
        long id = 1L;

        public List<AdminDtos.UserView> listUsers(int page, int size) {
            return users;
        }

        public long countUsers() {
            return users.size();
        }

        public Optional<AdminDtos.UserView> findUser(String username) {
            return users.stream().filter(user -> user.username().equals(username)).findFirst();
        }

        public AdminDtos.UserView createUser(String username, String passwordHash, String displayName) {
            AdminDtos.UserView view = new AdminDtos.UserView(id++, username, displayName, 1);
            users.add(view);
            return view;
        }
    }

    private static final class SymbolStore implements AdminStores.SymbolStore {
        final List<AdminDtos.SymbolView> symbols = new ArrayList<>();

        public AdminDtos.SymbolView createSymbol(
                String symbol, String baseAsset, String quoteAsset,
                int priceScale, int qtyScale, long tickSize, long lotSize) {
            AdminDtos.SymbolView view = new AdminDtos.SymbolView(
                    1L, symbol, baseAsset, quoteAsset, priceScale, qtyScale, tickSize, lotSize, 1);
            symbols.add(view);
            return view;
        }

        public List<AdminDtos.SymbolView> listSymbols(int page, int size) {
            return symbols;
        }

        public long countSymbols() {
            return symbols.size();
        }

        public Optional<AdminDtos.SymbolView> findBySymbol(String symbol) {
            return symbols.stream().filter(view -> view.symbol().equals(symbol)).findFirst();
        }
    }

    private static final class AuditStore implements AdminStores.AuditStore {
        public List<AdminDtos.OrderAuditView> orders(int page, int size) {
            return List.of();
        }

        public long orderCount() {
            return 0;
        }

        public List<AdminDtos.TradeAuditView> trades(int page, int size) {
            return List.of();
        }

        public long tradeCount() {
            return 0;
        }

        public List<AdminDtos.AuditLogView> auditLogs(int page, int size) {
            return List.of();
        }

        public long auditLogCount() {
            return 0;
        }
    }

    private MockMvc mockMvc() {
        return MockMvcBuilders.standaloneSetup(
                        new AdminUserController(new AdminUserService(new UserStore())),
                        new AdminSymbolController(new SymbolService(new SymbolStore())),
                        new AdminAuditController(new AuditQueryService(new AuditStore())),
                        new AdminShadowController(new ShadowStatusService()))
                .setControllerAdvice(new ApiExceptionHandler())
                .build();
    }

    @Test
    void createsUserAndListsIt() throws Exception {
        MockMvc mvc = mockMvc();
        mvc.perform(post("/api/admin/users")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"alice\",\"password\":\"correct-horse\",\"displayName\":\"Alice\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.username").value("alice"));
        mvc.perform(get("/api/admin/users"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total").value(1))
                .andExpect(jsonPath("$.items[0].username").value("alice"));
    }

    @Test
    void rejectsInvalidUserAndSymbol() throws Exception {
        MockMvc mvc = mockMvc();
        mvc.perform(post("/api/admin/users")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"\",\"password\":\"short\"}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/admin/symbols")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"symbol\":\"bad_symbol\",\"baseAsset\":\"BTC\",\"quoteAsset\":\"USDT\",\"priceScale\":2,\"qtyScale\":8,\"tickSize\":1,\"lotSize\":1}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void exposesShadowAndAuditEndpoints() throws Exception {
        MockMvc mvc = mockMvc();
        mvc.perform(get("/api/admin/shadow/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DISABLED"));
        mvc.perform(get("/api/admin/trades"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total").value(0));
    }
}