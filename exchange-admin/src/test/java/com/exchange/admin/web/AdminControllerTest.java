package com.exchange.admin.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.exchange.admin.rpc.AccountRpcPort;
import com.exchange.admin.service.AdminUserService;
import com.exchange.admin.service.ApiKeyService;
import com.exchange.admin.service.AuditQueryService;
import com.exchange.admin.service.DepositService;
import com.exchange.admin.service.QueueMonitorService;
import com.exchange.admin.service.ShadowStatusService;
import com.exchange.admin.service.SymbolService;
import com.exchange.admin.store.AdminStores;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class AdminControllerTest {

    private static final class UserStore implements AdminStores.UserStore {
        final List<AdminDtos.UserView> users = new ArrayList<>();
        final Map<Long, String> passwordHashes = new HashMap<>();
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

        public Optional<AdminDtos.UserView> findUserById(long userId) {
            return users.stream().filter(user -> user.id() == userId).findFirst();
        }

        public Optional<AdminStores.UserCredential> findCredential(String username) {
            return findUser(username).flatMap(user -> Optional.ofNullable(passwordHashes.get(user.id()))
                    .map(hash -> new AdminStores.UserCredential(
                            user.id(), user.username(), user.displayName(), hash, user.status())));
        }

        public AdminDtos.UserView createUser(String username, String passwordHash, String displayName) {
            AdminDtos.UserView view = new AdminDtos.UserView(id++, username, displayName, 1);
            users.add(view);
            passwordHashes.put(view.id(), passwordHash);
            return view;
        }

        public void updatePassword(long userId, String passwordHash) {
            if (findUserById(userId).isEmpty()) {
                throw new IllegalArgumentException("user not found: " + userId);
            }
            passwordHashes.put(userId, passwordHash);
        }
    }

    private static final class DepositStore implements AdminStores.DepositStore {
        final List<AdminDtos.DepositView> deposits = new ArrayList<>();

        public AdminDtos.DepositView insert(
                long userId, int accountId, String depositType, String requestId, long amount) {
            AdminDtos.DepositView view = new AdminDtos.DepositView(
                    deposits.size() + 1L, userId, accountId, depositType, amount, "PENDING", null,
                    requestId, "2026-12-13 21:00:00");
            deposits.add(view);
            return view;
        }

        public void markApplied(long depositId, long availableAfter) {
            update(depositId, "APPLIED", availableAfter);
        }

        public void markFailed(long depositId, String reason) {
            update(depositId, "FAILED", null);
        }

        public Optional<AdminDtos.DepositView> findByRequestId(String requestId) {
            return deposits.stream().filter(d -> d.requestId().equals(requestId)).findFirst();
        }

        public List<AdminDtos.DepositView> listDeposits(long userId, int page, int size) {
            return deposits.stream().filter(d -> d.userId() == userId).toList();
        }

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

    private static final class AccountRpc implements AccountRpcPort {
        public DepositAck deposit(long userId, int accountId, long amount) {
            return new DepositAck(RESULT_OK, accountId, 1_000_000L);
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
        UserStore userStore = new UserStore();
        AdminUserService userService = new AdminUserService(userStore);
        DepositService depositService =
                new DepositService(userService, new DepositStore(), new AccountRpc());
        QueueMonitorService queueMonitorService =
                new QueueMonitorService(false, "", "", "", "", 100L) {
                    @Override
                    public AdminDtos.QueueMonitorView snapshot() {
                        return new AdminDtos.QueueMonitorView(
                                true,
                                "2026-12-15T00:00:00Z",
                                List.of(new AdminDtos.QueueSourceView(
                                        "wal",
                                        "http://127.0.0.1:9104",
                                        true,
                                        null,
                                        List.of(new AdminDtos.QueueRecordView(
                                                "wal-order-slot-0-records", 12L, -1, -1.0)))));
                    }
                };
        return MockMvcBuilders.standaloneSetup(
                        new AdminUserController(userService, depositService),
                        new AdminSymbolController(new SymbolService(new SymbolStore())),
                        new AdminAuditController(new AuditQueryService(new AuditStore())),
                        new AdminShadowController(new ShadowStatusService()),
                        new AdminQueueController(queueMonitorService))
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
    void resetsUserPassword() throws Exception {
        MockMvc mvc = mockMvc();
        mvc.perform(post("/api/admin/users")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"alice\",\"password\":\"correct-horse\"}"))
                .andExpect(status().isCreated());
        mvc.perform(post("/api/admin/users/1/reset-password")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"password\":\"new-password-1\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(1))
                .andExpect(jsonPath("$.username").value("alice"));
        mvc.perform(post("/api/admin/users/1/reset-password")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"password\":\"short\"}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/admin/users/999/reset-password")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"password\":\"new-password-1\"}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void depositsToUserAccountAndListsDeposits() throws Exception {
        MockMvc mvc = mockMvc();
        mvc.perform(post("/api/admin/users")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"bob\",\"password\":\"correct-horse\"}"))
                .andExpect(status().isCreated());
        mvc.perform(post("/api/admin/users/1/deposit")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"accountId\":1,\"amount\":1000000,\"requestId\":\"it-1\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.accountId").value(1))
                .andExpect(jsonPath("$.depositType").value("SYSTEM_RECHARGE"))
                .andExpect(jsonPath("$.status").value("APPLIED"))
                .andExpect(jsonPath("$.availableAfter").value(1000000));
        mvc.perform(get("/api/admin/users/1/deposits"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total").value(1));
    }

    @Test
    void rejectsInvalidUserSymbolAndDeposit() throws Exception {
        MockMvc mvc = mockMvc();
        mvc.perform(post("/api/admin/users")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"\",\"password\":\"short\"}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/admin/symbols")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"symbol\":\"bad_symbol\",\"baseAsset\":\"BTC\",\"quoteAsset\":\"USDT\",\"priceScale\":2,\"qtyScale\":8,\"tickSize\":1,\"lotSize\":1}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/admin/users")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"carol\",\"password\":\"correct-horse\"}"))
                .andExpect(status().isCreated());
        mvc.perform(post("/api/admin/users/1/deposit")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"accountId\":1,\"amount\":0}"))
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

    @Test
    void exposesAggregatedAeronQueueRecordCounts() throws Exception {
        MockMvc mvc = mockMvc();
        mvc.perform(get("/api/admin/queues"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.enabled").value(true))
                .andExpect(jsonPath("$.sources[0].service").value("wal"))
                .andExpect(jsonPath("$.sources[0].reachable").value(true))
                .andExpect(jsonPath("$.sources[0].queues[0].name")
                        .value("wal-order-slot-0-records"))
                .andExpect(jsonPath("$.sources[0].queues[0].records").value(12));
        mvc.perform(get("/api/admin/monitor/queues"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.sources[0].queues[0].records").value(12));
    }
}
