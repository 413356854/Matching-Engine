package com.exchange.admin.service;

import com.exchange.admin.rpc.AccountBalancePort;
import com.exchange.admin.rpc.AccountBalancePort.Balance;
import com.exchange.admin.rpc.AccountBalanceUnavailableException;
import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.springframework.stereotype.Service;

/**
 * 后台「用户账户」查询：以 {@code sys_user} 为用户列表，按必选的币种账户
 * （{@code currencyId}，来自 {@code exchange_currency}，默认 USDT=1）向账户服务查询
 * 每个用户的实时余额（available/frozen/total，最小单位整数）。
 *
 * <p>支持按 {@code userId} 精准匹配用户（走主键查询，不做模糊匹配）。账户服务不可达时
 * 仍返回用户列表，通过 {@code balancesAvailable=false + balancesError} 说明余额暂不可用。</p>
 */
@Service
public class UserAccountService {

    /** USDT 币种账户 ID（exchange_currency / market.accounts：0=BTC、1=USDT、2=ETH）。 */
    public static final int DEFAULT_CURRENCY_ID = 1;

    private final AdminStores.UserStore userStore;
    private final AdminStores.CurrencyStore currencyStore;
    private final AccountBalancePort balancePort;

    public UserAccountService(
            AdminStores.UserStore userStore,
            AdminStores.CurrencyStore currencyStore,
            AccountBalancePort balancePort) {
        this.userStore = userStore;
        this.currencyStore = currencyStore;
        this.balancePort = balancePort;
    }

    /** 币种选项集（按 sort_order 排序）。 */
    public List<AdminDtos.CurrencyView> currencies() {
        return currencyStore.listCurrencies();
    }

    /**
     * 分页查询用户及所选币种的账户余额。
     *
     * @param userId     可选；非空时按 userId 精准匹配（仅返回该用户）
     * @param currencyId 必选币种账户 ID（默认 USDT=1，由调用方显式传入）
     */
    public AdminDtos.UserAccountPageResponse list(
            Long userId, int currencyId, int page, int size) {
        AdminUserService.validatePage(page, size);
        if (currencyId < 0) {
            throw new IllegalArgumentException("currencyId must be >= 0: " + currencyId);
        }
        AdminDtos.CurrencyView currency = currencyStore.findCurrencyById(currencyId)
                .orElseThrow(() -> new IllegalArgumentException(
                        "currency not found: " + currencyId));
        List<AdminDtos.UserView> users;
        long total;
        if (userId != null) {
            if (userId <= 0L) {
                throw new IllegalArgumentException("userId must be > 0: " + userId);
            }
            Optional<AdminDtos.UserView> user = userStore.findUserById(userId);
            users = user.map(List::of).orElse(List.of());
            total = users.size();
        } else {
            users = userStore.listUsers(page, size);
            total = userStore.countUsers();
        }

        boolean balancesAvailable = true;
        String balancesError = null;
        List<AdminDtos.UserAccountView> items = new ArrayList<>(users.size());
        for (AdminDtos.UserView user : users) {
            Long available = null;
            Long frozen = null;
            Long sum = null;
            if (balancesAvailable) {
                try {
                    Optional<Balance> match = balancePort.balances(user.id()).stream()
                            .filter(balance -> currency.code().equalsIgnoreCase(balance.currency()))
                            .findFirst();
                    if (match.isPresent()) {
                        available = match.get().available();
                        frozen = match.get().frozen();
                        sum = available + frozen;
                    }
                } catch (AccountBalanceUnavailableException e) {
                    balancesAvailable = false;
                    balancesError = e.getMessage();
                }
            }
            items.add(new AdminDtos.UserAccountView(
                    user.id(), user.username(), user.displayName(), user.status(),
                    currency.id(), currency.code(), currency.name(),
                    available, frozen, sum));
        }
        return new AdminDtos.UserAccountPageResponse(
                items, page, size, total,
                currency.id(), currency.code(), currency.name(),
                balancesAvailable, balancesError);
    }
}
