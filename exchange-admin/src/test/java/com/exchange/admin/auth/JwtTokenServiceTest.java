package com.exchange.admin.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.jsonwebtoken.JwtException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import org.junit.jupiter.api.Test;

class JwtTokenServiceTest {

    private static final String SECRET =
            "unit-test-jwt-secret-must-be-at-least-32-bytes-long-0123456789";
    private static final String ISSUER = "test-issuer";

    private static JwtTokenService service(String secret, Duration ttl, String issuer, Clock clock) {
        return new JwtTokenService(secret, ttl, issuer, clock);
    }

    @Test
    void issuesStandardHs256TokenAndParsesPrincipal() {
        Instant now = Instant.parse("2026-12-22T08:00:00Z");
        JwtTokenService tokens = service(
                SECRET, Duration.ofMinutes(30), ISSUER, Clock.fixed(now, ZoneOffset.UTC));

        JwtTokenService.IssuedToken issued = tokens.issue(42L, "alice", "Alice");

        assertThat(issued.expiresInSeconds()).isEqualTo(1800);
        String[] parts = issued.token().split("\\.");
        assertThat(parts).hasSize(3);
        String header = new String(Base64.getUrlDecoder().decode(parts[0]), StandardCharsets.UTF_8);
        assertThat(header).contains("\"alg\":\"HS256\"");

        JwtTokenService.JwtPrincipal principal = tokens.parse(issued.token());
        assertThat(principal.userId()).isEqualTo(42L);
        assertThat(principal.username()).isEqualTo("alice");
        assertThat(principal.displayName()).isEqualTo("Alice");
        assertThat(principal.expiresAtMillis()).isEqualTo(now.plus(Duration.ofMinutes(30)).toEpochMilli());
    }

    @Test
    void rejectsTamperedWrongSecretWrongIssuerAndExpiredTokens() {
        JwtTokenService tokens = service(
                SECRET, Duration.ofMinutes(30), ISSUER, Clock.systemUTC());
        String token = tokens.issue(7L, "bob", "Bob").token();

        char last = token.charAt(token.length() - 1);
        String tampered = token.substring(0, token.length() - 1) + (last == 'A' ? 'B' : 'A');
        assertThatThrownBy(() -> tokens.parse(tampered)).isInstanceOf(JwtException.class);

        JwtTokenService otherSecret = service(
                "another-unit-test-secret-at-least-32-bytes-long-9876543210",
                Duration.ofMinutes(30), ISSUER, Clock.systemUTC());
        assertThatThrownBy(() -> otherSecret.parse(token)).isInstanceOf(JwtException.class);

        JwtTokenService otherIssuer = service(
                SECRET, Duration.ofMinutes(30), "other-issuer", Clock.systemUTC());
        assertThatThrownBy(() -> otherIssuer.parse(token)).isInstanceOf(JwtException.class);

        // 用两小时前的时钟签发 30 分钟有效的 token，按当前时间解析必然过期
        JwtTokenService past = service(
                SECRET, Duration.ofMinutes(30), ISSUER,
                Clock.fixed(Instant.now().minus(Duration.ofHours(2)), ZoneOffset.UTC));
        String expired = past.issue(7L, "bob", "Bob").token();
        assertThatThrownBy(() -> tokens.parse(expired)).isInstanceOf(JwtException.class);

        assertThatThrownBy(() -> tokens.parse("not-a-jwt")).isInstanceOf(JwtException.class);
        assertThatThrownBy(() -> tokens.parse("")).isInstanceOf(JwtException.class);
    }

    @Test
    void validatesConfiguration() {
        Clock clock = Clock.systemUTC();
        assertThatThrownBy(() -> service("too-short", Duration.ofMinutes(1), ISSUER, clock))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service(SECRET, Duration.ZERO, ISSUER, clock))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service(SECRET, Duration.ofMinutes(1), " ", clock))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
