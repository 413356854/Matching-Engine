package com.exchange.marketdata.kline;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * symbolId 与 QuestDB 中 {@code symbol} 名称的映射（默认与 {@code history.symbols} 一致）。
 *
 * <p>查询接口按交易对名称筛选，匹配时忽略大小写与 {@code - / _} 分隔符：
 * {@code BTCUSDT}、{@code BTC-USDT}、{@code btc/usdt} 均解析为同一个 symbolId。
 * 未配置映射时回落到 {@code SYMBOL-<id>}，与 history / admin 审计表命名一致。</p>
 */
public final class SymbolNames {

    private final Map<Integer, String> byId;
    private final Map<String, Integer> byCompact;

    private SymbolNames(Map<Integer, String> byId, Map<String, Integer> byCompact) {
        this.byId = Map.copyOf(byId);
        this.byCompact = Map.copyOf(byCompact);
    }

    public static SymbolNames fromMap(Map<Integer, String> mapping) {
        Map<Integer, String> byId = new HashMap<>();
        Map<String, Integer> byCompact = new HashMap<>();
        if (mapping != null) {
            for (Map.Entry<Integer, String> entry : mapping.entrySet()) {
                if (entry.getKey() == null || entry.getKey() <= 0
                        || entry.getValue() == null || entry.getValue().isBlank()) {
                    continue;
                }
                String name = entry.getValue().strip();
                byId.put(entry.getKey(), name);
                byCompact.putIfAbsent(compact(name), entry.getKey());
            }
        }
        return new SymbolNames(byId, byCompact);
    }

    /** symbolId → 名称；未配置时回落 {@code SYMBOL-<id>}。 */
    public String name(int symbolId) {
        String name = byId.get(symbolId);
        return name != null ? name : "SYMBOL-" + symbolId;
    }

    /** 交易对名称（或 {@code SYMBOL-<id>}）→ symbolId；无法识别时返回 {@code null}。 */
    public Integer resolve(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String trimmed = raw.strip();
        Integer id = byCompact.get(compact(trimmed));
        if (id != null) {
            return id;
        }
        String upper = trimmed.toUpperCase(Locale.ROOT);
        if (upper.startsWith("SYMBOL-")) {
            try {
                int parsed = Integer.parseInt(upper.substring("SYMBOL-".length()));
                return parsed > 0 ? parsed : null;
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return null;
    }

    /** 归一化用于匹配的交易对键：忽略大小写与 {@code - / _} 分隔符（BTC-USDT → BTCUSDT）。 */
    static String compact(String value) {
        StringBuilder out = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '-' || c == '/' || c == '_' || Character.isWhitespace(c)) {
                continue;
            }
            out.append(Character.toUpperCase(c));
        }
        return out.toString();
    }
}
