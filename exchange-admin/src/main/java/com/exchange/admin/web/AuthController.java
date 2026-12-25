package com.exchange.admin.web;

import com.exchange.admin.service.AdminAuthService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** 登录认证接口：登录签发 JWT、当前登录用户查询。 */
@RestController
@RequestMapping("/api/auth")
public class AuthController {

    private final AdminAuthService authService;

    public AuthController(AdminAuthService authService) {
        this.authService = authService;
    }

    /** 用户名 + 密码登录，返回 JWT（Authorization: Bearer <token>）。 */
    @PostMapping("/login")
    public AdminDtos.LoginResponse login(@Valid @RequestBody AdminDtos.LoginRequest request) {
        return authService.login(request);
    }

    /** 当前登录用户（由 JwtAuthFilter 校验 token 后写入 request attribute）。 */
    @GetMapping("/me")
    public AdminDtos.MeResponse me(HttpServletRequest request) {
        Object userId = request.getAttribute(JwtAuthFilter.ATTR_USER_ID);
        if (!(userId instanceof Long id)) {
            throw new InvalidCredentialsException("未登录或 Token 无效");
        }
        return authService.me(id);
    }
}
