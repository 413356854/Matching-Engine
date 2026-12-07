package com.me.shared.order;

import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 交易对字符串的归一化缓存。
 *
 * <p>下单热路径（{@code OrderCommandAssembler}、{@code OrderServiceImpl}）每单都会
 * {@code strip().toUpperCase()}，100k/s 下会持续产生临时字符串和 CPU。交易对集合很小，
 * 这里缓存 raw → normalized 的映射；未知 symbol 有上限（1024），避免恶意输入把缓存撑大。
 */
public final class SymbolNormalizer {

    private static final int MAX_CACHE_SIZE = 1024;
    private static final ConcurrentHashMap<String, String> CACHE = new ConcurrentHashMap<>();

    private SymbolNormalizer() {
    }

    public static String normalize(String symbol) {
        if (symbol == null || symbol.isEmpty()) {
            return "";
        }
        String cached = CACHE.get(symbol);
        if (cached != null) {
            return cached;
        }
        String normalized = symbol.strip().toUpperCase(Locale.ROOT);
        if (normalized.isEmpty()) {
            return "";
        }
        if (CACHE.size() < MAX_CACHE_SIZE) {
            String previous = CACHE.putIfAbsent(symbol, normalized);
            if (previous != null) {
                return previous;
            }
        }
        return normalized;
    }
}
