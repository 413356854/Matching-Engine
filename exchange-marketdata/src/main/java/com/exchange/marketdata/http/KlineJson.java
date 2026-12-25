package com.exchange.marketdata.http;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.market.Side;
import com.exchange.marketdata.trade.TradeRecord;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 行情 HTTP 接口共用的查询串解析、JSON 拼装与响应工具（纯 JDK，替代源实现的 Spring
 * Controller + Jackson 视图对象）。
 */
final class KlineJson {

    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private KlineJson() {
    }

    static Map<String, String> parseQueryString(String rawQuery) {
        Map<String, String> params = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return params;
        }
        for (String pair : rawQuery.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int equals = pair.indexOf('=');
            String encodedKey = equals >= 0 ? pair.substring(0, equals) : pair;
            String encodedValue = equals >= 0 ? pair.substring(equals + 1) : "";
            String key;
            String value;
            try {
                key = URLDecoder.decode(encodedKey, StandardCharsets.UTF_8);
                value = URLDecoder.decode(encodedValue, StandardCharsets.UTF_8);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("invalid query string");
            }
            if (!key.isEmpty()) {
                params.put(key, value);
            }
        }
        return params;
    }

    /** 单条 K 线视图：与源 {@code KlineView} 字段一致，并额外提供微秒时间戳。 */
    static void appendKline(StringBuilder out, Kline kline) {
        out.append("{\"symbol\":\"")
                .append(escapeJson(kline.symbol()))
                .append("\",\"interval\":\"")
                .append(kline.interval().label())
                .append("\",\"bucketStart\":\"")
                .append(KlineInterval.toInstant(kline.bucketStartMicros()))
                .append("\",\"bucketStartMicros\":").append(kline.bucketStartMicros())
                .append(",\"openPrice\":").append(kline.openPrice())
                .append(",\"highPrice\":").append(kline.highPrice())
                .append(",\"lowPrice\":").append(kline.lowPrice())
                .append(",\"closePrice\":").append(kline.closePrice())
                .append(",\"volume\":").append(kline.volume())
                .append(",\"amount\":").append(kline.amount())
                .append(",\"tradeCount\":").append(kline.tradeCount())
                .append('}');
    }

    static void appendKlines(StringBuilder out, List<Kline> klines) {
        out.append('[');
        if (klines != null) {
            for (int i = 0; i < klines.size(); i++) {
                if (i > 0) {
                    out.append(',');
                }
                appendKline(out, klines.get(i));
            }
        }
        out.append(']');
    }

    static String klineQueryJson(
            boolean success,
            String reason,
            String symbol,
            String interval,
            List<Kline> klines) {
        StringBuilder out = new StringBuilder(256);
        out.append("{\"success\":").append(success)
                .append(",\"reason\":");
        appendNullableString(out, reason);
        out.append(",\"symbol\":");
        appendNullableString(out, symbol);
        out.append(",\"interval\":");
        appendNullableString(out, interval);
        out.append(",\"klines\":");
        appendKlines(out, klines);
        out.append('}');
        return out.toString();
    }

    static String klineClearJson(boolean success, String reason, long deletedCount) {
        StringBuilder out = new StringBuilder(96);
        out.append("{\"success\":").append(success)
                .append(",\"reason\":");
        appendNullableString(out, reason);
        out.append(",\"deletedCount\":").append(deletedCount).append('}');
        return out.toString();
    }

    /** 单笔最新成交视图：与源 {@code TradeView} 字段一致，并额外提供微秒时间戳。 */
    static void appendTrade(StringBuilder out, TradeRecord trade, String symbol) {
        out.append("{\"tradeId\":").append(trade.tradeId())
                .append(",\"symbol\":\"").append(escapeJson(symbol)).append('"')
                .append(",\"price\":").append(trade.price())
                .append(",\"quantity\":").append(trade.quantity())
                .append(",\"amount\":").append(trade.amount())
                .append(",\"takerSide\":");
        if (trade.takerSide() == Side.BUY.code()) {
            out.append("\"BUY\"");
        } else if (trade.takerSide() == Side.SELL.code()) {
            out.append("\"SELL\"");
        } else {
            out.append("null");
        }
        out.append(",\"executedAt\":\"")
                .append(KlineInterval.toInstant(trade.executedAtMicros()))
                .append("\",\"executedAtMicros\":").append(trade.executedAtMicros())
                .append('}');
    }

    static void appendTrades(StringBuilder out, List<TradeRecord> trades, String symbol) {
        out.append('[');
        if (trades != null) {
            for (int i = 0; i < trades.size(); i++) {
                if (i > 0) {
                    out.append(',');
                }
                appendTrade(out, trades.get(i), symbol);
            }
        }
        out.append(']');
    }

    static String tradeQueryJson(
            boolean success,
            String reason,
            String symbol,
            List<TradeRecord> trades) {
        StringBuilder out = new StringBuilder(256);
        out.append("{\"success\":").append(success)
                .append(",\"reason\":");
        appendNullableString(out, reason);
        out.append(",\"symbol\":");
        appendNullableString(out, symbol);
        out.append(",\"trades\":");
        appendTrades(out, trades, symbol == null ? "" : symbol);
        out.append('}');
        return out.toString();
    }

    static void appendNullableString(StringBuilder out, String value) {
        if (value == null) {
            out.append("null");
        } else {
            out.append('"').append(escapeJson(value)).append('"');
        }
    }

    static String escapeJson(String value) {
        if (value == null) {
            return "";
        }
        StringBuilder out = new StringBuilder(value.length() + 8);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append("\\u")
                                .append(HEX[(c >> 12) & 0xf])
                                .append(HEX[(c >> 8) & 0xf])
                                .append(HEX[(c >> 4) & 0xf])
                                .append(HEX[c & 0xf]);
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.toString();
    }

    static String errorJson(int status, String error, String message) {
        return "{\"status\":" + status
                + ",\"error\":\"" + escapeJson(error) + "\""
                + ",\"message\":\"" + escapeJson(message == null ? "" : message) + "\"}";
    }

    static void writeJson(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
