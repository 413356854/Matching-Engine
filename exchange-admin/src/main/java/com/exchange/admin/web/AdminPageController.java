package com.exchange.admin.web;

import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

/**
 * 管理后台页面入口：静态资源位于 {@code classpath:/static/admin/}，无需额外的前端构建。
 *
 * <p>{@code /} 与 {@code /admin} 统一跳转到 {@code /admin/}，保证页面内的相对资源路径可用；
 * {@code /admin/} 由 Spring MVC 转发到静态首页；{@code /admin/users/} 转发到用户管理页；
 * {@code /admin/user-accounts/} 转发到用户账户页；{@code /admin/history-orders/} 转发到历史委托页；
 * {@code /admin/history-trades/} 转发到撮合成交页；{@code /admin/funds-flow/} 转发到账户流水页。</p>
 */
@Controller
public class AdminPageController {

    @GetMapping("/")
    public String index() {
        return "redirect:/admin/";
    }

    @GetMapping("/admin")
    public String adminRedirect() {
        return "redirect:/admin/";
    }

    @GetMapping("/admin/")
    public String adminPage() {
        return "forward:/admin/index.html";
    }

    @GetMapping("/admin/users")
    public String usersRedirect() {
        return "redirect:/admin/users/";
    }

    @GetMapping("/admin/users/")
    public String usersPage() {
        return "forward:/admin/users.html";
    }

    @GetMapping("/admin/user-accounts")
    public String userAccountsRedirect() {
        return "redirect:/admin/user-accounts/";
    }

    @GetMapping("/admin/user-accounts/")
    public String userAccountsPage() {
        return "forward:/admin/user-accounts.html";
    }

    @GetMapping("/admin/history-orders")
    public String historyOrdersRedirect() {
        return "redirect:/admin/history-orders/";
    }

    @GetMapping("/admin/history-orders/")
    public String historyOrdersPage() {
        return "forward:/admin/history-orders.html";
    }

    @GetMapping("/admin/history-trades")
    public String historyTradesRedirect() {
        return "redirect:/admin/history-trades/";
    }

    @GetMapping("/admin/history-trades/")
    public String historyTradesPage() {
        return "forward:/admin/history-trades.html";
    }

    @GetMapping("/admin/funds-flow")
    public String fundsFlowRedirect() {
        return "redirect:/admin/funds-flow/";
    }

    @GetMapping("/admin/funds-flow/")
    public String fundsFlowPage() {
        return "forward:/admin/funds-flow.html";
    }
}
