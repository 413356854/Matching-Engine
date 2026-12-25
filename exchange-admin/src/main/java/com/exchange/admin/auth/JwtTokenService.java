package com.exchange.admin.auth;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import javax.crypto.SecretKey;

/**
 * 管理端登录 JWT 的签发与校验（HS256）。
 *
 * <p>Token 载荷：{@code iss}（签发方）、{@code sub}（用户名）、{@code uid}（sys_user.id）、
 * {@code displayName}、{@code iat}、{@code exp}。签名密钥与有效期由
 * {@code exchange.admin.jwt.*} 配置（见 {@link AuthConfig}）。</p>
 */
public class JwtTokenService {

    /** 校验通过后的登录身份。 */
    public record JwtPrincipal(
            long userId, String username, String displayName, long expiresAtMillis) {
    }

    /** 签发结果：紧凑 JWT 字符串 + 有效期秒数（写入 LoginResponse.expiresIn）。 */
    public record IssuedToken(String token, long expiresInSeconds) {
    }

    private final SecretKey key;
    private final Duration ttl;
    private final String issuer;
    private final Clock clock;

    public JwtTokenService(String secret, Duration ttl, String issuer, Clock clock) {
        if (secret == null || secret.getBytes(StandardCharsets.UTF_8).length < 32) {
            throw new IllegalArgumentException(
                    "exchange.admin.jwt.secret must be at least 32 bytes for HS256");
        }
        if (ttl == null || ttl.isZero() || ttl.isNegative()) {
            throw new IllegalArgumentException("exchange.admin.jwt.expire-minutes must be > 0");
        }
        if (issuer == null || issuer.isBlank()) {
            throw new IllegalArgumentException("exchange.admin.jwt.issuer must not be blank");
        }
        this.key = Keys.hmacShaKeyFor(secret.getBytes(StandardCharsets.UTF_8));
        this.ttl = ttl;
        this.issuer = issuer;
        this.clock = clock;
    }

    /** 为用户签发 JWT（HS256，带过期时间）。 */
    public IssuedToken issue(long userId, String username, String displayName) {
        Instant now = clock.instant();
        Instant expiresAt = now.plus(ttl);
        String token = Jwts.builder()
                .issuer(issuer)
                .subject(username)
                .claim("uid", userId)
                .claim("displayName", displayName)
                .issuedAt(Date.from(now))
                .expiration(Date.from(expiresAt))
                .signWith(key, Jwts.SIG.HS256)
                .compact();
        return new IssuedToken(token, ttl.toSeconds());
    }

    /**
     * 校验签名、签发方与过期时间并返回登录身份。
     *
     * @throws JwtException token 非法、签名不匹配、签发方不符或已过期
     */
    public JwtPrincipal parse(String token) {
        if (token == null || token.isBlank()) {
            throw new JwtException("token is blank");
        }
        Claims claims = Jwts.parser()
                .verifyWith(key)
                .requireIssuer(issuer)
                .build()
                .parseSignedClaims(token)
                .getPayload();
        String username = claims.getSubject();
        Object uidClaim = claims.get("uid");
        if (username == null || username.isBlank() || !(uidClaim instanceof Number number)) {
            throw new JwtException("token missing subject or uid");
        }
        String displayName = claims.get("displayName", String.class);
        long expiresAt = claims.getExpiration() == null ? 0L : claims.getExpiration().getTime();
        return new JwtPrincipal(number.longValue(), username, displayName, expiresAt);
    }
}
