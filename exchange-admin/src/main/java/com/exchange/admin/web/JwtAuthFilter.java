package com.exchange.admin.web;

import com.exchange.admin.auth.JwtTokenService;
import io.jsonwebtoken.JwtException;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * 管理端 JWT 鉴权过滤器。
 *
 * <p>{@code exchange.admin.security-enabled=true}（默认）时，除登录接口
 * {@code POST /api/auth/login} 与健康检查 {@code /api/admin/health} 外，所有
 * {@code /api/**} 请求必须携带 {@code Authorization: Bearer <JWT>}；
 * 校验通过后把 userId / username / displayName 写入 request attribute 供 Controller 使用。
 * 校验失败返回 401 JSON。静态资源（{@code /admin/**}）不在此过滤器范围，由页面自身登录后调用接口。</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class JwtAuthFilter extends OncePerRequestFilter {

    public static final String ATTR_USER_ID = "exchange.admin.userId";
    public static final String ATTR_USERNAME = "exchange.admin.username";
    public static final String ATTR_DISPLAY_NAME = "exchange.admin.displayName";

    private static final String BEARER_PREFIX = "Bearer ";
    private static final Set<String> PUBLIC_API_PATHS = Set.of("/api/auth/login", "/api/admin/health");

    private final boolean enabled;
    private final JwtTokenService tokenService;

    public JwtAuthFilter(
            @Value("${exchange.admin.security-enabled:true}") boolean enabled,
            JwtTokenService tokenService) {
        this.enabled = enabled;
        this.tokenService = tokenService;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String path = request.getRequestURI();
        if (!enabled
                || !path.startsWith("/api/")
                || PUBLIC_API_PATHS.contains(path)
                || "OPTIONS".equalsIgnoreCase(request.getMethod())) {
            chain.doFilter(request, response);
            return;
        }
        String authorization = request.getHeader("Authorization");
        if (authorization == null || !authorization.startsWith(BEARER_PREFIX)) {
            unauthorized(response, "缺少 Bearer Token");
            return;
        }
        String token = authorization.substring(BEARER_PREFIX.length()).trim();
        if (token.isEmpty()) {
            unauthorized(response, "Bearer Token 为空");
            return;
        }
        try {
            JwtTokenService.JwtPrincipal principal = tokenService.parse(token);
            request.setAttribute(ATTR_USER_ID, principal.userId());
            request.setAttribute(ATTR_USERNAME, principal.username());
            request.setAttribute(ATTR_DISPLAY_NAME, principal.displayName());
        } catch (JwtException | IllegalArgumentException e) {
            unauthorized(response, "Token 无效或已过期");
            return;
        }
        chain.doFilter(request, response);
    }

    private static void unauthorized(HttpServletResponse response, String message) throws IOException {
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setContentType("application/json;charset=UTF-8");
        String escaped = message.replace("\\", "\\\\").replace("\"", "\\\"");
        response.getWriter().write("{\"status\":401,\"error\":\"Unauthorized\",\"message\":\""
                + escaped + "\"}");
    }
}
