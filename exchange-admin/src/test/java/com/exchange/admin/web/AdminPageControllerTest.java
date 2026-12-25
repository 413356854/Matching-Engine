package com.exchange.admin.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.forwardedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class AdminPageControllerTest {

    private final MockMvc mockMvc = MockMvcBuilders
            .standaloneSetup(new AdminPageController())
            .build();

    @Test
    void redirectsRootAndAdminToAdminPage() throws Exception {
        mockMvc.perform(get("/"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/admin/"));
        mockMvc.perform(get("/admin"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/admin/"));
    }

    @Test
    void forwardsAdminPageToStaticIndex() throws Exception {
        mockMvc.perform(get("/admin/"))
                .andExpect(status().isOk())
                .andExpect(forwardedUrl("/admin/index.html"));
    }

    @Test
    void routesUserAccountsPageToStaticHtml() throws Exception {
        mockMvc.perform(get("/admin/user-accounts"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/admin/user-accounts/"));
        mockMvc.perform(get("/admin/user-accounts/"))
                .andExpect(status().isOk())
                .andExpect(forwardedUrl("/admin/user-accounts.html"));
    }

    @Test
    void packagesUserAccountsPageAndScript() throws Exception {
        String html = readText("static/admin/user-accounts.html");
        assertThat(html)
                .contains("用户账户")
                .contains("currencySelect")
                .contains("required")
                .contains("userIdInput")
                .contains("精准匹配")
                .contains("accountBody")
                .contains("rechargeDialog")
                .contains("rechargeAmountInput")
                .contains("系统充值")
                .contains("/admin/user-accounts.js")
                .contains("/admin/styles.css");

        String script = readText("static/admin/user-accounts.js");
        assertThat(script)
                .contains("/api/admin/user-accounts")
                .contains("/currencies")
                .contains("DEFAULT_CURRENCY_CODE = 'USDT'")
                .contains("currencyId")
                .contains("userIdFilter")
                .contains("loadCurrencies")
                .contains("loadAccounts")
                .contains("formatUnits")
                .contains("DEPOSIT_TYPE_SYSTEM_RECHARGE")
                .contains("系统充值")
                .contains("/deposit")
                .contains("rechargeAmountInput")
                .contains("parseRechargeAmount");

        assertThat(readText("static/admin/index.html"))
                .contains("/admin/user-accounts/")
                .contains("用户账户");
        assertThat(readText("static/admin/users.html"))
                .contains("/admin/user-accounts/")
                .contains("用户账户");
    }

    @Test
    void routesUsersPageToStaticHtml() throws Exception {
        mockMvc.perform(get("/admin/users"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/admin/users/"));
        mockMvc.perform(get("/admin/users/"))
                .andExpect(status().isOk())
                .andExpect(forwardedUrl("/admin/users.html"));
    }

    @Test
    void packagesUserManagementPageAndScript() throws Exception {
        String html = readText("static/admin/users.html");
        assertThat(html)
                .contains("用户管理")
                .contains("新增用户")
                .contains("重置密码")
                .contains("sys_user")
                .contains("userBody")
                .contains("/admin/users.js")
                .contains("/admin/styles.css");

        String script = readText("static/admin/users.js");
        assertThat(script)
                .contains("/api/admin/users")
                .contains("/reset-password")
                .contains("loadUsers")
                .contains("createUser")
                .contains("resetPassword");

        String index = readText("static/admin/index.html");
        assertThat(index).contains("/admin/users/").contains("用户管理");
    }

    @Test
    void packagesRealtimeMonitorPageAndAssets() throws Exception {
        String html = readText("static/admin/index.html");
        assertThat(html)
                .contains("实时监控")
                .contains("序号")
                .contains("下单流转顺序")
                .contains("定义大小")
                .contains("使用大小")
                .contains("占用比例")
                .contains("累计计数")
                .contains("累计值")
                .contains("cumulativeTable")
                .contains("Aeron 队列按字节展示")
                .contains("/admin/app.js")
                .contains("/admin/styles.css");

        String script = readText("static/admin/app.js");
        assertThat(script)
                        .contains("/api/admin/queues")
                        .contains("累计计数")
                        .contains("isCumulativeMetric")
                        .contains("createCumulativeRow")
                        .contains("renderCumulativeTable")
                        .contains("在途")
                        .contains("order-submit-wal-aeron")
                        .contains("order-freeze-ack-wal-aeron")
                        .contains("order-insert-slot-")
                        .contains("order-update-slot-")
                        .contains("order-slot-")
                        .contains("-history-aeron")
                        .contains("-trade-aeron")
                        .contains("account-funds-flow-aeron")
                        .contains("marketdata-tick-aeron")
                        .contains("history-kafka")
                        .contains("wal-freeze-ack-watermark-records")
                        .contains("wal-freeze-watermark-records")
                        .contains("wal-settle-watermark-records")
                        .contains("剩余")
                        .contains("formatSignedInteger")
                        .contains("formatByteSize")
                        .contains("未连接")
                        .contains("queue-index")
                        .contains("QUEUE_FLOW_ORDER")
                        .contains("queueFlowRank")
                        .contains("formatPercent")
                        .contains("loadQueues");

        assertThat(new ClassPathResource("static/admin/styles.css").exists()).isTrue();
    }

    @Test
    void routesHistoryPagesAndQueriesHistoryApis() throws Exception {
        mockMvc.perform(get("/admin/history-orders"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/admin/history-orders/"));
        mockMvc.perform(get("/admin/history-orders/"))
                .andExpect(status().isOk())
                .andExpect(forwardedUrl("/admin/history-orders.html"));
        mockMvc.perform(get("/admin/history-trades"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/admin/history-trades/"));
        mockMvc.perform(get("/admin/history-trades/"))
                .andExpect(status().isOk())
                .andExpect(forwardedUrl("/admin/history-trades.html"));
        mockMvc.perform(get("/admin/funds-flow"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/admin/funds-flow/"));
        mockMvc.perform(get("/admin/funds-flow/"))
                .andExpect(status().isOk())
                .andExpect(forwardedUrl("/admin/funds-flow.html"));

        String ordersHtml = readText("static/admin/history-orders.html");
        assertThat(ordersHtml)
                .contains("历史委托")
                .contains("order_history")
                .contains("userIdInput")
                .contains("orderIdInput")
                .contains("statusSelect")
                .contains("orderBody")
                .contains("/admin/history-orders.js")
                .contains("/admin/styles.css");
        assertThat(readText("static/admin/history-orders.js"))
                .contains("/api/admin/history/orders")
                .contains("loadOrders")
                .contains("userId")
                .contains("from")
                .contains("to");

        String tradesHtml = readText("static/admin/history-trades.html");
        assertThat(tradesHtml)
                .contains("撮合成交")
                .contains("mf_trade")
                .contains("tradeIdInput")
                .contains("orderIdInput")
                .contains("tradeBody")
                .contains("/admin/history-trades.js");
        assertThat(readText("static/admin/history-trades.js"))
                .contains("/api/admin/history/trades")
                .contains("loadTrades")
                .contains("userOrderId");

        String fundsHtml = readText("static/admin/funds-flow.html");
        assertThat(fundsHtml)
                .contains("账户流水")
                .contains("mf_funds_flow")
                .contains("accountInput")
                .contains("opSelect")
                .contains("flowBody")
                .contains("/admin/funds-flow.js");
        assertThat(readText("static/admin/funds-flow.js"))
                .contains("/api/admin/history/funds-flow")
                .contains("loadFlows")
                .contains("occurredAtMicros");

        for (String page : new String[] {
                "static/admin/index.html", "static/admin/users.html",
                "static/admin/user-accounts.html", "static/admin/history-orders.html",
                "static/admin/history-trades.html", "static/admin/funds-flow.html"}) {
            assertThat(readText(page))
                    .as(page)
                    .contains("/admin/history-orders/")
                    .contains("/admin/history-trades/")
                    .contains("/admin/funds-flow/")
                    .contains("历史委托")
                    .contains("撮合成交")
                    .contains("账户流水");
        }
    }

    @Test
    void packagesJwtLoginDialogAndAuthScript() throws Exception {
        for (String page : new String[] {
                "static/admin/index.html", "static/admin/users.html",
                "static/admin/user-accounts.html", "static/admin/history-orders.html",
                "static/admin/history-trades.html", "static/admin/funds-flow.html"}) {
            assertThat(readText(page))
                    .as(page)
                    .contains("/admin/auth.js")
                    .contains("loginDialog")
                    .contains("loginUsernameInput")
                    .contains("loginPasswordInput")
                    .contains("authButton");
        }
        assertThat(readText("static/admin/auth.js"))
                .contains("/api/auth/login")
                .contains("Authorization")
                .contains("MFAdminAuth");
    }

    private static String readText(String path) throws Exception {
        ClassPathResource resource = new ClassPathResource(path);
        assertThat(resource.exists()).isTrue();
        return new String(resource.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    }
}
