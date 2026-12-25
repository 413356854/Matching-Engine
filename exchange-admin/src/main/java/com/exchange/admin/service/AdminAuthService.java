package com.exchange.admin.service;

import com.exchange.admin.auth.JwtTokenService;
import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import com.exchange.admin.web.InvalidCredentialsException;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;

/** 管理端登录：校验 sys_user 用户名/BCrypt 密码并签发 JWT。 */
@Service
public class AdminAuthService {

    private final AdminStores.UserStore userStore;
    private final JwtTokenService tokenService;
    private final PasswordEncoder passwordEncoder = new BCryptPasswordEncoder();

    public AdminAuthService(AdminStores.UserStore userStore, JwtTokenService tokenService) {
        this.userStore = userStore;
        this.tokenService = tokenService;
    }

    /** 校验用户名 + 密码（BCrypt）与账号状态；失败统一抛 401，避免暴露用户是否存在。 */
    public AdminDtos.LoginResponse login(AdminDtos.LoginRequest request) {
        String username = request.username() == null ? "" : request.username().trim();
        String password = request.password() == null ? "" : request.password();
        AdminStores.UserCredential credential = username.isEmpty()
                ? null
                : userStore.findCredential(username).orElse(null);
        if (credential == null
                || !passwordEncoder.matches(password, credential.passwordHash())
                || credential.status() != 1) {
            throw new InvalidCredentialsException("用户名或密码错误");
        }
        JwtTokenService.IssuedToken issued = tokenService.issue(
                credential.id(), credential.username(), credential.displayName());
        return new AdminDtos.LoginResponse(
                issued.token(),
                "Bearer",
                issued.expiresInSeconds(),
                credential.id(),
                credential.username(),
                credential.displayName());
    }

    /** 根据 token 中的 userId 读取最新用户信息；用户已不存在时按未授权处理。 */
    public AdminDtos.MeResponse me(long userId) {
        AdminDtos.UserView user = userStore.findUserById(userId)
                .orElseThrow(() -> new InvalidCredentialsException("登录用户不存在"));
        return new AdminDtos.MeResponse(user.id(), user.username(), user.displayName());
    }
}
