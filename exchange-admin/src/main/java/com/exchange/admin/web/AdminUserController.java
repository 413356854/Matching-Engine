package com.exchange.admin.web;

import com.exchange.admin.service.AdminUserService;
import com.exchange.admin.service.DepositService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/admin/users")
public class AdminUserController {

    private final AdminUserService userService;
    private final DepositService depositService;

    public AdminUserController(AdminUserService userService, DepositService depositService) {
        this.userService = userService;
        this.depositService = depositService;
    }

    @GetMapping
    public AdminDtos.PageResponse<AdminDtos.UserView> list(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return userService.list(page, size);
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public AdminDtos.UserView create(@Valid @RequestBody AdminDtos.CreateUserRequest request) {
        return userService.create(request);
    }

    /** 重置用户密码：新密码经 BCrypt 哈希后覆盖 sys_user.password_hash。 */
    @PostMapping("/{userId}/reset-password")
    public AdminDtos.UserView resetPassword(
            @PathVariable long userId, @Valid @RequestBody AdminDtos.ResetPasswordRequest request) {
        return userService.resetPassword(userId, request.password());
    }

    /** 充值：入金到该用户指定的币种账户（由账户服务执行，admin 记录流水）。 */
    @PostMapping("/{userId}/deposit")
    @ResponseStatus(HttpStatus.CREATED)
    public AdminDtos.DepositView deposit(
            @PathVariable long userId, @Valid @RequestBody AdminDtos.CreateDepositRequest request) {
        return depositService.deposit(userId, request);
    }

    @GetMapping("/{userId}/deposits")
    public AdminDtos.PageResponse<AdminDtos.DepositView> deposits(
            @PathVariable long userId,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return depositService.list(userId, page, size);
    }
}
