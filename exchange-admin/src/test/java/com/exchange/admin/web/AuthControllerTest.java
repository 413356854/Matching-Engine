package com.exchange.admin.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.exchange.admin.auth.JwtTokenService;
import com.exchange.admin.service.AdminAuthService;
import com.exchange.admin.store.AdminStores;
import com.jayway.jsonpath.JsonPath;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class AuthControllerTest {

    private static final String SECRET =
            "unit-test-jwt-secret-must-be-at-least-32-bytes-long-0123456789";

    private static final class UserStore implements AdminStores.UserStore {
        final Map<Long, AdminDtos.UserView> users = new HashMap<>();
        final Map<Long, String> hashes = new HashMap<>();
        final Map<String, Long> idsByName = new HashMap<>();

        void add(long id, String username, String displayName, String hash, int status) {
            AdminDtos.UserView view = new AdminDtos.UserView(id, username, displayName, status);
            users.put(id, view);
            hashes.put(id, hash);
            idsByName.put(username, id);
        }

        @Override
        public List<AdminDtos.UserView> listUsers(int page, int size) {
            return List.copyOf(users.values());
        }

        @Override
        public long countUsers() {
            return users.size();
        }

        @Override
        public Optional<AdminDtos.UserView> findUser(String username) {
            return Optional.ofNullable(idsByName.get(username)).map(users::get);
        }

        @Override
        public Optional<AdminDtos.UserView> findUserById(long userId) {
            return Optional.ofNullable(users.get(userId));
        }

        @Override
        public Optional<AdminStores.UserCredential> findCredential(String username) {
            return findUser(username)
                    .map(user -> new AdminStores.UserCredential(
                            user.id(), user.username(), user.displayName(),
                            hashes.get(user.id()), user.status()));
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

    private final UserStore store = new UserStore();
    private final JwtTokenService jwtTokenService = new JwtTokenService(
            SECRET, Duration.ofMinutes(120), "test-issuer", Clock.systemUTC());
    private final MockMvc mockMvc;

    AuthControllerTest() {
        BCryptPasswordEncoder encoder = new BCryptPasswordEncoder();
        store.add(7L, "alice", "Alice", encoder.encode("correct-horse"), 1);
        store.add(8L, "disabled", "Disabled", encoder.encode("correct-horse"), 0);
        AdminAuthService authService = new AdminAuthService(store, jwtTokenService);
        mockMvc = MockMvcBuilders.standaloneSetup(new AuthController(authService))
                .setControllerAdvice(new ApiExceptionHandler())
                .addFilters(new JwtAuthFilter(true, jwtTokenService))
                .build();
    }

    @Test
    void loginIssuesJwtAndMeReturnsCurrentUser() throws Exception {
        MvcResult login = mockMvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"alice\",\"password\":\"correct-horse\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.token").isNotEmpty())
                .andExpect(jsonPath("$.tokenType").value("Bearer"))
                .andExpect(jsonPath("$.expiresIn").value(7200))
                .andExpect(jsonPath("$.userId").value(7))
                .andExpect(jsonPath("$.username").value("alice"))
                .andExpect(jsonPath("$.displayName").value("Alice"))
                .andReturn();
        String token = JsonPath.read(login.getResponse().getContentAsString(), "$.token");

        JwtTokenService.JwtPrincipal principal = jwtTokenService.parse(token);
        assertThat(principal.userId()).isEqualTo(7L);
        assertThat(principal.username()).isEqualTo("alice");

        mockMvc.perform(get("/api/auth/me").header("Authorization", "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.userId").value(7))
                .andExpect(jsonPath("$.username").value("alice"))
                .andExpect(jsonPath("$.displayName").value("Alice"));

        mockMvc.perform(get("/api/auth/me"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void loginRejectsWrongPasswordUnknownAndDisabledUsers() throws Exception {
        mockMvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"alice\",\"password\":\"wrong-password\"}"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.message").value("用户名或密码错误"));

        mockMvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"nobody\",\"password\":\"correct-horse\"}"))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"disabled\",\"password\":\"correct-horse\"}"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void loginValidatesRequiredFieldsAndMeRejectsUnknownTokenUser() throws Exception {
        mockMvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"\",\"password\":\"\"}"))
                .andExpect(status().isBadRequest());

        String orphanToken = jwtTokenService.issue(999L, "ghost", "Ghost").token();
        mockMvc.perform(get("/api/auth/me").header("Authorization", "Bearer " + orphanToken))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.message").value("登录用户不存在"));
    }
}
