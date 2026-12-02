package com.me.order.service;

/**
 * 交易对 {@code BASE-QUOTE} 的解析结果。
 *
 * <p>上线交易对在 {@link OrderConfigCache#load()} 时一次性解析成 map；下单 / 成交热路径
 * 直接按 symbol 取缓存，不再逐单 {@link #parse}。
 */
public record ParsedSymbol(String base, String quote) {

    /**
     * 解析已归一化（strip + 大写）的 symbol；格式非法返回 {@code null}。
     */
    public static ParsedSymbol parse(String symbol) {
        if (symbol == null) {
            return null;
        }
        int dash = symbol.indexOf('-');
        if (dash <= 0 || dash != symbol.lastIndexOf('-') || dash == symbol.length() - 1) {
            return null;
        }
        String base = symbol.substring(0, dash);
        String quote = symbol.substring(dash + 1);
        return base.isEmpty() || quote.isEmpty() ? null : new ParsedSymbol(base, quote);
    }
}
