package com.exchange.admin.web;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.admin.auth.JwtTokenService;
import java.time.Clock;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class JwtAuthFilterTest {

    private static final String SECRET =
            "unit-test-jwt-secret-must-be-at-least-32-bytes-long-0123456789";
    private static final String ISSUER = "test-issuer";

    private final JwtTokenService tokens = new JwtTokenService(
            SECRET, Duration.ofMinutes(30), ISSUER, Clock.systemUTC());
    private final JwtAuthFilter filter = new JwtAuthFilter(true, tokens);

    private static MockHttpServletRequest request(String method, String uri) {
        return new MockHttpServletRequest(method, uri);
    }

    @Test
    void rejectsMissingMalformedOrForeignBearerToken() throws Exception {
        MockHttpServletResponse missing = new MockHttpServletResponse();
        MockFilterChain missingChain = new MockFilterChain();
        filter.doFilter(request("GET", "/api/admin/users"), missing, missingChain);
        assertThat(missing.getStatus()).isEqualTo(401);
        assertThat(missing.getContentType()).contains("application/json");
        assertThat(missing.getContentAsString()).contains("Unauthorized");
        assertThat(missingChain.getRequest()).isNull();

        MockHttpServletResponse malformed = new MockHttpServletResponse();
        MockHttpServletRequest malformedRequest = request("GET", "/api/admin/users");
        malformedRequest.addHeader("Authorization", "Bearer wrong");
        MockFilterChain malformedChain = new MockFilterChain();
        filter.doFilter(malformedRequest, malformed, malformedChain);
        assertThat(malformed.getStatus()).isEqualTo(401);
        assertThat(malformed.getContentAsString()).contains("Token 无效或已过期");
        assertThat(malformedChain.getRequest()).isNull();

        String foreignToken = new JwtTokenService(
                        "another-unit-test-secret-at-least-32-bytes-long-9876543210",
                        Duration.ofMinutes(30), ISSUER, Clock.systemUTC())
                .issue(1L, "mallory", "Mallory").token();
        MockHttpServletResponse foreign = new MockHttpServletResponse();
        MockHttpServletRequest foreignRequest = request("GET", "/api/admin/users");
        foreignRequest.addHeader("Authorization", "Bearer " + foreignToken);
        MockFilterChain foreignChain = new MockFilterChain();
        filter.doFilter(foreignRequest, foreign, foreignChain);
        assertThat(foreign.getStatus()).isEqualTo(401);
        assertThat(foreignChain.getRequest()).isNull();
    }

    @Test
    void allowsValidJwtAndExposesPrincipalAttributes() throws Exception {
        String token = tokens.issue(42L, "alice", "Alice").token();
        MockHttpServletResponse response = new MockHttpServletResponse();
        MockHttpServletRequest authorized = request("GET", "/api/admin/users");
        authorized.addHeader("Authorization", "Bearer " + token);
        MockFilterChain chain = new MockFilterChain();

        filter.doFilter(authorized, response, chain);

        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(chain.getRequest()).isNotNull();
        assertThat(authorized.getAttribute(JwtAuthFilter.ATTR_USER_ID)).isEqualTo(42L);
        assertThat(authorized.getAttribute(JwtAuthFilter.ATTR_USERNAME)).isEqualTo("alice");
        assertThat(authorized.getAttribute(JwtAuthFilter.ATTR_DISPLAY_NAME)).isEqualTo("Alice");
    }

    @Test
    void allowsLoginHealthActuatorAndNonApiPathsWithoutToken() throws Exception {
        for (String path : new String[] {
                "/api/auth/login", "/api/admin/health", "/actuator/health", "/admin/"}) {
            MockHttpServletResponse response = new MockHttpServletResponse();
            MockFilterChain chain = new MockFilterChain();
            filter.doFilter(request("POST", path), response, chain);
            assertThat(response.getStatus()).as(path).isEqualTo(200);
            assertThat(chain.getRequest()).as(path).isNotNull();
        }
    }

    @Test
    void disabledFilterAllowsApi() throws Exception {
        JwtAuthFilter disabled = new JwtAuthFilter(false, tokens);
        MockHttpServletResponse response = new MockHttpServletResponse();
        MockFilterChain chain = new MockFilterChain();
        disabled.doFilter(request("GET", "/api/admin/users"), response, chain);
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(chain.getRequest()).isNotNull();
    }
}
