package com.exchange.websocket.service;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 交易对名称 ↔ symbolId 映射（由 {@code config/market.properties} 的 {@code market.symbols}
 * 构造，symbolId = 列表下标 + 1，与 Order / Admin 的 symbolId 对齐）。
 *
 * <p>客户端输入忽略大小写与 {@code - / _} 分隔符：{@code BTC-USDT}、{@code BTCUSDT}、
 * {@code btc/usdt} 都解析为同一个 symbolId；回执与推送统一使用配置文件中的规范名称
 * （如 {@code BTC-USDT}）。</p>
 */
public final class SymbolDirectory {

    private final Map<Integer, String> byId;
    private final Map<String, Integer> byNormalized;
    private final Map<String, Integer> byCompact;

    private SymbolDirectory(
            Map<Integer, String> byId,
            Map<String, Integer> byNormalized,
            Map<String, Integer> byCompact) {
        this.byId = Map.copyOf(byId);
        this.byNormalized = Map.copyOf(byNormalized);
        this.byCompact = Map.copyOf(byCompact);
    }

    /** 由配置中的交易对名称列表构造：下标 0 对应 symbolId=1。 */
    public static SymbolDirectory fromNames(List<String> names) {
        Map<Integer, String> mapping = new LinkedHashMap<>();
        if (names != null) {
            for (int i = 0; i < names.size(); i++) {
                String name = names.get(i);
                if (name == null || name.isBlank()) {
                    continue;
                }
                mapping.put(i + 1, name.strip());
            }
        }
        return fromMap(mapping);
    }

    /** 由 symbolId → 名称映射构造。 */
    public static SymbolDirectory fromMap(Map<Integer, String> mapping) {
        Map<Integer, String> byId = new LinkedHashMap<>();
        Map<String, Integer> byNormalized = new HashMap<>();
        Map<String, Integer> byCompact = new HashMap<>();
        if (mapping != null) {
            mapping.entrySet().stream()
                    .filter(entry -> entry.getKey() != null && entry.getKey() > 0
                            && entry.getValue() != null && !entry.getValue().isBlank())
                    .sorted(Map.Entry.comparingByKey())
                    .forEach(entry -> {
                        String name = entry.getValue().strip();
                        byId.put(entry.getKey(), name);
                        byNormalized.putIfAbsent(normalize(name), entry.getKey());
                        byCompact.putIfAbsent(compact(name), entry.getKey());
                    });
        }
        return new SymbolDirectory(byId, byNormalized, byCompact);
    }

    /** 交易对名称 → symbolId；无法识别时返回 {@code null}。 */
    public Integer resolve(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String normalized = normalize(raw);
        Integer id = byNormalized.get(normalized);
        if (id != null) {
            return id;
        }
        return byCompact.get(compact(normalized));
    }

    /** symbolId → 规范交易对名称；未注册返回 {@code null}。 */
    public String name(int symbolId) {
        return byId.get(symbolId);
    }

    /** 已注册的 symbolId（升序）。 */
    public List<Integer> symbolIds() {
        return byId.keySet().stream().sorted().toList();
    }

    public int size() {
        return byId.size();
    }

    /** 归一化用于匹配的名称：去空白、转大写、{@code / _} 统一为 {@code -}。 */
    static String normalize(String raw) {
        return raw.strip()
                .toUpperCase(Locale.ROOT)
                .replace('/', '-')
                .replace('_', '-')
                .replaceAll("\\s+", "");
    }

    /** 去除所有分隔符的紧凑键：{@code BTC-USDT -> BTCUSDT}。 */
    static String compact(String normalized) {
        StringBuilder out = new StringBuilder(normalized.length());
        for (int i = 0; i < normalized.length(); i++) {
            char c = normalized.charAt(i);
            if (c != '-' && c != '/' && c != '_' && !Character.isWhitespace(c)) {
                out.append(c);
            }
        }
        return out.toString();
    }
}
