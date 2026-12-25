package com.exchange.admin.bot.service;

import com.exchange.admin.bot.config.BotProperties;
import com.exchange.admin.rpc.AccountBalancePort;
import com.exchange.admin.rpc.AccountBalanceUnavailableException;
import com.exchange.admin.rpc.AccountRpcPort;
import com.exchange.admin.store.AdminStores;
import com.exchange.admin.trade.MarketCatalog;
import com.exchange.admin.web.AdminDtos;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * 启动时为机器人默认用户补齐演示资金。
 *
 * <p>{@code app.bot.initial-deposits} 配置的是<b>目标余额</b>（展示单位）。启动时通过
 * {@link AccountBalancePort} 读取账户服务实时余额，按「目标 -（可用 + 冻结）」的差额投递
 * {@code DEPOSIT} 命令（{@link AccountRpcPort#deposit}，Aeron RPC → Account Settle WAL）；
 * 已达到目标则不重复充值，因此重启不会让余额无限增长。入金通道与 Admin 交易页模拟充值
 * （{@code POST /api/trade/recharges}）完全一致。</p>
 */
@Component
public class BotAccountBootstrap {

    private static final Logger log = LoggerFactory.getLogger(BotAccountBootstrap.class);

    private final BotProperties properties;
    private final AccountBalancePort balancePort;
    private final AccountRpcPort accountRpc;
    private final AdminStores.CurrencyStore currencyStore;
    private final MarketCatalog market;

    public BotAccountBootstrap(
            BotProperties properties,
            AccountBalancePort balancePort,
            AccountRpcPort accountRpc,
            AdminStores.CurrencyStore currencyStore,
            MarketCatalog market) {
        this.properties = properties;
        this.balancePort = balancePort;
        this.accountRpc = accountRpc;
        this.currencyStore = currencyStore;
        this.market = market;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void bootstrap() {
        if (!properties.enabled()) {
            return;
        }
        long userId = properties.userId();
        Map<String, Long> balances;
        try {
            balances = currentBalances(userId);
        } catch (AccountBalanceUnavailableException e) {
            log.warn("bot initial deposit skipped: 账户余额查询不可用（{}）", e.getMessage());
            return;
        } catch (RuntimeException e) {
            log.warn("bot initial deposit skipped: 账户余额查询失败（{}）", e.toString());
            return;
        }

        List<AdminDtos.CurrencyView> currencies;
        try {
            currencies = currencyStore.listCurrencies();
        } catch (RuntimeException e) {
            log.warn("bot initial deposit skipped: 币种配置读取失败（{}）", e.toString());
            return;
        }

        properties.initialDeposits().forEach((currencyCode, displayAmount) -> {
            AdminDtos.CurrencyView currency = findCurrency(currencies, currencyCode);
            if (currency == null) {
                log.warn("bot initial deposit skipped: currency not found, currency={}",
                        currencyCode);
                return;
            }
            int accountId = market.accountId(currency.code());
            if (accountId < 0) {
                log.warn("bot initial deposit skipped: currency not registered in "
                        + "config/market.properties, currency={}", currencyCode);
                return;
            }
            long target;
            try {
                target = toLedgerAmount(displayAmount, currency.rawScale());
            } catch (ArithmeticException e) {
                log.warn("bot initial deposit skipped: amount overflow, currency={}, amount={}",
                        currencyCode, displayAmount);
                return;
            }
            long held = balances.getOrDefault(currency.code().toUpperCase(Locale.ROOT), 0L);
            if (held >= target) {
                return;
            }
            long delta = target - held;
            try {
                AccountRpcPort.DepositAck ack =
                        accountRpc.deposit(userId, accountId, delta);
                if (ack.result() != AccountRpcPort.RESULT_OK || ack.accountId() != accountId) {
                    log.warn("bot initial deposit rejected: userId={}, currency={}, "
                                    + "amount={}, result={}, ackAccountId={}",
                            userId, currencyCode, delta, ack.result(), ack.accountId());
                    return;
                }
                log.info("bot initial deposit applied: userId={}, currency={}, amount={}",
                        userId, currencyCode, delta);
            } catch (RuntimeException e) {
                log.warn("bot initial deposit failed: userId={}, currency={}, amount={}",
                        userId, currency.code(), delta, e);
            }
        });
    }

    private Map<String, Long> currentBalances(long userId) {
        Map<String, Long> balances = new HashMap<>();
        for (AccountBalancePort.Balance balance : balancePort.balances(userId)) {
            if (balance.currency() == null) {
                continue;
            }
            balances.merge(balance.currency().toUpperCase(Locale.ROOT),
                    balance.available() + balance.frozen(), Long::sum);
        }
        return balances;
    }

    private static AdminDtos.CurrencyView findCurrency(
            List<AdminDtos.CurrencyView> currencies, String currencyCode) {
        for (AdminDtos.CurrencyView currency : currencies) {
            if (currency.code() != null && currency.code().equalsIgnoreCase(currencyCode)) {
                return currency;
            }
        }
        return null;
    }

    /** 展示金额 × 10^rawScale；溢出时抛出 {@link ArithmeticException}。 */
    private static long toLedgerAmount(BigDecimal displayAmount, int scale) {
        return displayAmount.movePointRight(scale)
                .setScale(0, RoundingMode.DOWN)
                .longValueExact();
    }
}
