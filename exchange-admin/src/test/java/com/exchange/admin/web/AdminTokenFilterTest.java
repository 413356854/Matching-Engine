package com.exchange.admin.web;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class AdminTokenFilterTest {

    private final AdminTokenFilter filter = new AdminTokenFilter(true, "secret-token");

    private static MockHttpServletRequest request(String method, String uri) {
        return new MockHttpServletRequest(method, uri);
    }

    @Test
    void rejectsMissingOrWrongBearerToken() throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();
        MockFilterChain chain = new MockFilterChain();
        filter.doFilter(request("GET", "/api/admin/users"), response, chain);
        assertThat(response.getStatus()).isEqualTo(401);
        assertThat(chain.getRequest()).isNull();

        MockHttpServletResponse wrong = new MockHttpServletResponse();
        MockHttpServletRequest wrongRequest = request("GET", "/api/admin/users");
        wrongRequest.addHeader("Authorization", "Bearer wrong");
        filter.doFilter(wrongRequest, wrong, new MockFilterChain());
        assertThat(wrong.getStatus()).isEqualTo(401);
    }

    @Test
    void allowsValidTokenAndActuatorHealth() throws Exception {
        MockHttpServletResponse ok = new MockHttpServletResponse();
        MockHttpServletRequest authorized = request("GET", "/api/admin/users");
        authorized.addHeader("Authorization", "Bearer secret-token");
        MockFilterChain chain = new MockFilterChain();
        filter.doFilter(authorized, ok, chain);
        assertThat(ok.getStatus()).isEqualTo(200);
        assertThat(chain.getRequest()).isNotNull();

        MockHttpServletResponse health = new MockHttpServletResponse();
        filter.doFilter(request("GET", "/actuator/health"), health, new MockFilterChain());
        assertThat(health.getStatus()).isEqualTo(200);
    }

    @Test
    void disabledFilterAllowsApi() throws Exception {
        AdminTokenFilter disabled = new AdminTokenFilter(false, "secret-token");
        MockHttpServletResponse response = new MockHttpServletResponse();
        disabled.doFilter(request("GET", "/api/admin/users"), response, new MockFilterChain());
        assertThat(response.getStatus()).isEqualTo(200);
    }
}