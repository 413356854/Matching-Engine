package com.exchange.bootstrap.config;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * 交易对 / 币种账户注册表（Account、Order 启动器共用一份配置 {@code config/market.properties}）。
 *
 * <p>ID 约定（与 admin 表 {@code exchange_symbol.id}、{@code history.symbols} 对齐）：</p>
 * <ul>
 *   <li>{@code accountId} = {@code market.accounts} 列表下标（0 起）；</li>
 *   <li>{@code symbolId} = {@code market.symbols} 列表下标 + 1（1 起）。</li>
 * </ul>
 *
 * <p>启动期解析并校验：币种账户/交易对必须唯一，交易对的 base/quote 必须已注册；
 * 非法配置直接抛出 {@link IllegalArgumentException}，避免服务带着半套交易对起来。</p>
 */
public final class MarketRegistry {

    /** 默认币种账户顺序：0=BTC、1=USDT、2=ETH。 */
    public static final List<String> DEFAULT_ACCOUNTS = List.of("BTC", "USDT", "ETH");
    /** 默认交易对顺序：1=BTC-USDT、2=ETH-USDT。 */
    public static final List<String> DEFAULT_SYMBOLS = List.of("BTC-USDT", "ETH-USDT");

    private final List<String> accounts;
    private final List<String> symbols;

    private MarketRegistry(List<String> accounts, List<String> symbols) {
        if (accounts.isEmpty()) {
            throw new IllegalArgumentException("market.accounts must not be empty");
        }
        if (symbols.isEmpty()) {
            throw new IllegalArgumentException("market.symbols must not be empty");
        }
        Set<String> accountSet = new LinkedHashSet<>();
        for (String account : accounts) {
            if (!accountSet.add(account)) {
                throw new IllegalArgumentException("duplicate account: " + account);
            }
        }
        Set<String> symbolSet = new LinkedHashSet<>();
        for (String symbol : symbols) {
            if (!symbolSet.add(symbol)) {
                throw new IllegalArgumentException("duplicate symbol: " + symbol);
            }
            int dash = symbol.indexOf('-');
            if (dash <= 0 || dash == symbol.length() - 1) {
                throw new IllegalArgumentException("invalid symbol (expected BASE-QUOTE): " + symbol);
            }
            String base = symbol.substring(0, dash);
            String quote = symbol.substring(dash + 1);
            if (!accountSet.contains(base) || !accountSet.contains(quote)) {
                throw new IllegalArgumentException("symbol " + symbol
                        + " references unregistered account (accounts=" + accounts + ")");
            }
        }
        this.accounts = List.copyOf(accounts);
        this.symbols = List.copyOf(symbols);
    }

    /** 读取 {@code config/market.properties}（支持 {@code -Dmarket.*} 覆盖）。 */
    public static MarketRegistry load() {
        return load(ServiceConfig.load("market"));
    }

    public static MarketRegistry load(ServiceConfig config) {
        return of(
                parseAccounts(config.get("market.accounts", String.join(",", DEFAULT_ACCOUNTS))),
                parseSymbols(config.get("market.symbols", String.join(",", DEFAULT_SYMBOLS))));
    }

    public static MarketRegistry of(List<String> accounts, List<String> symbols) {
        List<String> normalizedAccounts = new ArrayList<>(accounts.size());
        for (String account : accounts) {
            normalizedAccounts.add(normalizeAccount(account));
        }
        List<String> normalizedSymbols = new ArrayList<>(symbols.size());
        for (String symbol : symbols) {
            normalizedSymbols.add(normalizeSymbol(symbol));
        }
        return new MarketRegistry(normalizedAccounts, normalizedSymbols);
    }

    /** 币种账户名 → accountId；未注册返回 -1。 */
    public int accountId(String account) {
        String normalized = normalizeAccount(account);
        return accounts.indexOf(normalized);
    }

    /** 交易对 → symbolId（1 起）；未注册返回 -1。{@code BTC/USDT} 与 {@code btc-usdt} 等价。 */
    public int symbolId(String symbol) {
        int index = symbols.indexOf(normalizeSymbol(symbol));
        return index < 0 ? -1 : index + 1;
    }

    public String accountName(int accountId) {
        if (accountId < 0 || accountId >= accounts.size()) {
            throw new IllegalArgumentException("invalid accountId: " + accountId);
        }
        return accounts.get(accountId);
    }

    public String symbolName(int symbolId) {
        if (symbolId <= 0 || symbolId > symbols.size()) {
            throw new IllegalArgumentException("invalid symbolId: " + symbolId);
        }
        return symbols.get(symbolId - 1);
    }

    public String baseAccount(int symbolId) {
        String symbol = symbolName(symbolId);
        return symbol.substring(0, symbol.indexOf('-'));
    }

    public String quoteAccount(int symbolId) {
        String symbol = symbolName(symbolId);
        return symbol.substring(symbol.indexOf('-') + 1);
    }

    /** 交易对基础币种账户的 accountId（卖单冻结该币种账户）。 */
    public int baseAccountId(int symbolId) {
        return accountId(baseAccount(symbolId));
    }

    /** 交易对计价币种账户的 accountId（买单冻结该币种账户）。 */
    public int quoteAccountId(int symbolId) {
        return accountId(quoteAccount(symbolId));
    }

    public int accountCount() {
        return accounts.size();
    }

    public int symbolCount() {
        return symbols.size();
    }

    /** 已注册的 symbolId（1..n，升序）。 */
    public List<Integer> symbolIds() {
        List<Integer> ids = new ArrayList<>(symbols.size());
        for (int i = 1; i <= symbols.size(); i++) {
            ids.add(i);
        }
        return ids;
    }

    public List<String> symbols() {
        return symbols;
    }

    public List<String> accounts() {
        return accounts;
    }

    private static List<String> parseAccounts(String raw) {
        List<String> result = new ArrayList<>();
        for (String entry : raw.split(",")) {
            if (!entry.isBlank()) {
                result.add(entry.trim());
            }
        }
        return result;
    }

    private static List<String> parseSymbols(String raw) {
        List<String> result = new ArrayList<>();
        for (String entry : raw.split(",")) {
            if (!entry.isBlank()) {
                result.add(entry.trim());
            }
        }
        return result;
    }

    private static String normalizeAccount(String account) {
        if (account == null) {
            return "";
        }
        return account.trim().toUpperCase(Locale.ROOT);
    }

    /** 归一化交易对：大小写不敏感，{@code /}、{@code _}、{@code -} 统一为 {@code -}。 */
    private static String normalizeSymbol(String symbol) {
        if (symbol == null) {
            return "";
        }
        return symbol.trim()
                .toUpperCase(Locale.ROOT)
                .replace('/', '-')
                .replace('_', '-');
    }
}
