package com.exchange.admin.web;

import com.exchange.admin.service.UserAccountService;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 后台「用户账户」查询：sys_user 用户列表 + 必选币种的实时余额（账户服务）。 */
@RestController
@RequestMapping("/api/admin/user-accounts")
public class AdminUserAccountController {

    private final UserAccountService userAccountService;

    public AdminUserAccountController(UserAccountService userAccountService) {
        this.userAccountService = userAccountService;
    }

    /** 币种选项集（exchange_currency，按 sort_order 排序）。 */
    @GetMapping("/currencies")
    public List<AdminDtos.CurrencyView> currencies() {
        return userAccountService.currencies();
    }

    /**
     * 分页查询用户及其所选币种的账户余额。
     *
     * @param userId     可选；精准匹配 sys_user.id
     * @param currencyId 必选币种账户 ID（0=BTC、1=USDT、2=ETH；页面默认 USDT）
     */
    @GetMapping
    public AdminDtos.UserAccountPageResponse list(
            @RequestParam(required = false) Long userId,
            @RequestParam int currencyId,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return userAccountService.list(userId, currencyId, page, size);
    }
}
