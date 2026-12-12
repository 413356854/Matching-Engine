package com.exchange.admin.service;

import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import java.util.List;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;

@Service
public class AdminUserService {

    private final AdminStores.UserStore userStore;
    private final PasswordEncoder passwordEncoder = new BCryptPasswordEncoder();

    public AdminUserService(AdminStores.UserStore userStore) {
        this.userStore = userStore;
    }

    public AdminDtos.PageResponse<AdminDtos.UserView> list(int page, int size) {
        validatePage(page, size);
        return new AdminDtos.PageResponse<>(
                userStore.listUsers(page, size), page, size, userStore.countUsers());
    }

    public AdminDtos.UserView create(AdminDtos.CreateUserRequest request) {
        if (userStore.findUser(request.username()).isPresent()) {
            throw new IllegalArgumentException("username already exists: " + request.username());
        }
        return userStore.createUser(
                request.username().trim(),
                passwordEncoder.encode(request.password()),
                request.displayName());
    }

    static void validatePage(int page, int size) {
        if (page < 0 || size < 1 || size > 200) {
            throw new IllegalArgumentException("page must be >=0 and size in 1..200");
        }
    }
}