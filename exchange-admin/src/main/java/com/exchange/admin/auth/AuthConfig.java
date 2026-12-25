package com.exchange.admin.auth;

import java.time.Clock;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** 从 application.yml 的 {@code exchange.admin.jwt.*} 装配 JWT 服务。 */
@Configuration
public class AuthConfig {

    @Bean
    public JwtTokenService jwtTokenService(
            @Value("${exchange.admin.jwt.secret}") String secret,
            @Value("${exchange.admin.jwt.expire-minutes:120}") long expireMinutes,
            @Value("${exchange.admin.jwt.issuer:matching-flash-admin}") String issuer) {
        return new JwtTokenService(
                secret, Duration.ofMinutes(expireMinutes), issuer, Clock.systemUTC());
    }
}
