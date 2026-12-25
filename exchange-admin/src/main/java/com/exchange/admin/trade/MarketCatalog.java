package com.exchange.admin.trade;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import org.springframework.stereotype.Component;

/**
 * 交易对 / 币种账户注册表（读取 {@code config/market.properties}）。
 *
 * <p>ID 约定与 Order/Account 服务一致：{@code accountId} = {@code market.accounts} 下标（0 起），
 * {@code symbolId} = {@code market.symbols} 下标 + 1。Admin 下单桥接必须使用同一 symbolId，
 * 否则 Gateway 会把委托路由到不存在的 Order Slot 引擎。</p>
 */
@Component
public class MarketCatalog {

    public static final List<String> DEFAULT_ACCOUNTS = List.of("BTC", "USDT", "ETH");
    public static final List<String> DEFAULT_SYMBOLS = List.of("BTC-USDT", "ETH-USDT");

    private final List<String> accounts;
    private final List<String> symbols;

    public MarketCatalog() {
        Properties properties = loadProperties();
        String accountsRaw = firstNonBlank(
                System.getProperty("market.accounts"),
                properties.getProperty("market.accounts"),
                String.join(",", DEFAULT_ACCOUNTS));
        String symbolsRaw = firstNonBlank(
                System.getProperty("market.symbols"),
                properties.getProperty("market.symbols"),
                String.join(",", DEFAULT_SYMBOLS));
        this.accounts = normalizeAccounts(parseList(accountsRaw));
        this.symbols = normalizeSymbols(parseList(symbolsRaw));
    }

    private MarketCatalog(List<String> accounts, List<String> symbols) {
        this.accounts = List.copyOf(accounts);
        this.symbols = List.copyOf(symbols);
    }

    /** 测试/显式装配用。 */
    public static MarketCatalog of(List<String> accounts, List<String> symbols) {
        return new MarketCatalog(
                normalizeAccounts(new ArrayList<>(accounts)),
                normalizeSymbols(new ArrayList<>(symbols)));
    }

    private static Properties loadProperties() {
        Properties properties = new Properties();
        Path file = Path.of("config", "market.properties");
        if (Files.isRegularFile(file)) {
            try (InputStream in = Files.newInputStream(file)) {
                properties.load(in);
            } catch (IOException e) {
                throw new IllegalStateException("failed to load " + file, e);
            }
        }
        return properties;
    }

    private static String firstNonBlank(String... values) {
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return "";
    }

    private static List<String> parseList(String raw) {
        List<String> result = new ArrayList<>();
        for (String entry : raw.split(",")) {
            if (!entry.isBlank()) {
                result.add(entry.trim());
            }
        }
        return result;
    }

    private static List<String> normalizeAccounts(List<String> raw) {
        List<String> result = new ArrayList<>(raw.size());
        for (String account : raw) {
            result.add(account.trim().toUpperCase(Locale.ROOT));
        }
        return result.isEmpty() ? List.copyOf(DEFAULT_ACCOUNTS) : result;
    }

    private static List<String> normalizeSymbols(List<String> raw) {
        List<String> result = new ArrayList<>(raw.size());
        for (String symbol : raw) {
            result.add(normalizeSymbol(symbol));
        }
        return result.isEmpty() ? List.copyOf(DEFAULT_SYMBOLS) : result;
    }

    public List<String> accounts() {
        return accounts;
    }

    public List<String> symbols() {
        return symbols;
    }

    /** 币种账户名 → accountId；未注册返回 -1。 */
    public int accountId(String account) {
        if (account == null) {
            return -1;
        }
        return accounts.indexOf(account.trim().toUpperCase(Locale.ROOT));
    }

    public String accountName(int accountId) {
        if (accountId < 0 || accountId >= accounts.size()) {
            throw new IllegalArgumentException("invalid accountId: " + accountId);
        }
        return accounts.get(accountId);
    }

    /** 交易对 → symbolId（1 起）；未注册返回 -1。{@code btc/usdt} 与 {@code BTC-USDT} 等价。 */
    public int symbolId(String symbol) {
        if (symbol == null) {
            return -1;
        }
        int index = symbols.indexOf(normalizeSymbol(symbol));
        return index < 0 ? -1 : index + 1;
    }

    public static String normalizeSymbol(String raw) {
        if (raw == null) {
            return "";
        }
        return raw.trim().toUpperCase(Locale.ROOT)
                .replace('/', '-')
                .replace('_', '-');
    }
}
