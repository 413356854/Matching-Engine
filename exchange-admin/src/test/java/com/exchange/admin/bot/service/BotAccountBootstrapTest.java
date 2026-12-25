package com.exchange.admin.bot.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.admin.bot.config.BotProperties;
import com.exchange.admin.rpc.AccountBalancePort;
import com.exchange.admin.rpc.AccountBalanceUnavailableException;
import com.exchange.admin.rpc.AccountRpcPort;
import com.exchange.admin.store.AdminStores;
import com.exchange.admin.trade.MarketCatalog;
import com.exchange.admin.web.AdminDtos;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class BotAccountBootstrapTest {

    private static BotProperties properties() {
        return new BotProperties(
                true,
                9001L,
                List.of("BTC-USDT", "ETH-USDT"),
                500L,
                new BigDecimal("100"),
                Map.of(
                        "USDT", new BigDecimal("1000000"),
                        "BTC", new BigDecimal("100"),
                        "ETH", new BigDecimal("1000")),
                new BotProperties.Binance(null, null, null, 0, 0, 0, 0));
    }

    private static final class CurrencyStore implements AdminStores.CurrencyStore {
        @Override
        public List<AdminDtos.CurrencyView> listCurrencies() {
            return List.of(
                    new AdminDtos.CurrencyView(0, "BTC", "比特币", 8, 8, 1, 1),
                    new AdminDtos.CurrencyView(1, "USDT", "泰达币", 2, 10, 1, 2),
                    new AdminDtos.CurrencyView(2, "ETH", "以太坊", 8, 8, 1, 3));
        }

        @Override
        public Optional<AdminDtos.CurrencyView> findCurrencyById(int currencyId) {
            return Optional.empty();
        }
    }

    private static final class StubAccountRpc implements AccountRpcPort {
        final List<String> deposits = new ArrayList<>();

        @Override
        public DepositAck deposit(long userId, int accountId, long amount) {
            deposits.add(userId + ":" + accountId + ":" + amount);
            return new DepositAck(RESULT_OK, accountId, amount);
        }
    }

    @Test
    void topsUpOnlyTheMissingBalanceDifference() {
        AccountBalancePort balances = userId -> List.of(
                new AccountBalancePort.Balance("USDT", 1_000_000L * 10_000_000_000L, 0L),
                new AccountBalancePort.Balance("BTC", 50L * 100_000_000L, 0L),
                new AccountBalancePort.Balance("ETH", 0L, 200L * 100_000_000L));
        StubAccountRpc accountRpc = new StubAccountRpc();
        BotAccountBootstrap bootstrap = new BotAccountBootstrap(
                properties(),
                balances,
                accountRpc,
                new CurrencyStore(),
                MarketCatalog.of(
                        List.of("BTC", "USDT", "ETH"), List.of("BTC-USDT", "ETH-USDT")));

        bootstrap.bootstrap();

        // 0=BTC、2=ETH；USDT 已达到目标，不重复充值。
        assertThat(accountRpc.deposits).containsExactlyInAnyOrder(
                "9001:0:5000000000",
                "9001:2:80000000000");
    }

    @Test
    void skipsDepositWhenBalancesUnavailable() {
        AccountBalancePort balances = userId -> {
            throw new AccountBalanceUnavailableException("account service down");
        };
        StubAccountRpc accountRpc = new StubAccountRpc();
        BotAccountBootstrap bootstrap = new BotAccountBootstrap(
                properties(),
                balances,
                accountRpc,
                new CurrencyStore(),
                MarketCatalog.of(
                        List.of("BTC", "USDT", "ETH"), List.of("BTC-USDT", "ETH-USDT")));

        bootstrap.bootstrap();

        assertThat(accountRpc.deposits).isEmpty();
    }
}
