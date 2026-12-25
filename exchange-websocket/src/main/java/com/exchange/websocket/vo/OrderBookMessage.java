package com.exchange.websocket.vo;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.exchange.common.market.OrderBookSnapshot;
import com.exchange.marketdata.vo.KlineView;
import com.exchange.marketdata.vo.TradeView;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

/**
 * 服务端推给前端的盘口消息。
 *
 * <p>{@code type} 区分消息用途：</p>
 * <ul>
 *   <li>{@code subscribed} / {@code unsubscribed}：订阅变更回执，只带 symbol / depth；</li>
 *   <li>{@code orderbook}：盘口快照，带买卖梯、买一/卖一、盘口版本号、最新成交、
 *       各周期最新 K 线与快照时间；</li>
 *   <li>{@code error}：协议错误，{@code reason} 是错误码。</li>
 * </ul>
 * 与消息用途无关的字段为 {@code null} 时不会出现在 JSON 中。
 *
 * <p>最新成交与 K 线不单独订阅：每帧 {@code orderbook} 消息都附带该交易对缓存中的最新
 * 50 笔成交（{@code trades}，最新在前）与各配置周期当前正在聚合的最新 K 线
 * （{@code klines}），前端与盘口共用同一次订阅与推送。前端按 {@code bucketStart} 决定
 * 覆盖最后一根还是追加新柱子。</p>
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record OrderBookMessage(
        String type,
        String symbol,
        Integer depth,
        Long version,
        List<DepthLevel> bids,
        List<DepthLevel> asks,
        Long bestBid,
        Long bestAsk,
        List<TradeView> trades,
        List<KlineView> klines,
        String timestamp,
        String reason) {

    private static final DateTimeFormatter ISO_INSTANT = DateTimeFormatter.ISO_INSTANT;

    /** 用缓存的盘口快照生成一帧 {@code orderbook} 消息，按客户端 {@code depth} 截取前 N 档。 */
    public static OrderBookMessage snapshot(
            OrderBookSnapshot snapshot,
            String symbol,
            int depth,
            List<TradeView> trades,
            List<KlineView> klines) {
        List<DepthLevel> bids = toLevels(snapshot.bids(), depth);
        List<DepthLevel> asks = toLevels(snapshot.asks(), depth);
        Long bestBid = bids.isEmpty() ? null : bids.get(0).price();
        Long bestAsk = asks.isEmpty() ? null : asks.get(0).price();
        return new OrderBookMessage(
                "orderbook", symbol, depth, snapshot.version(),
                bids, asks, bestBid, bestAsk,
                trades == null ? List.of() : List.copyOf(trades),
                klines == null ? List.of() : List.copyOf(klines),
                ISO_INSTANT.format(instantOfMicros(snapshot.timestampMicros())), null);
    }

    public static OrderBookMessage subscribed(String symbol, int depth) {
        return new OrderBookMessage(
                "subscribed", symbol, depth, null,
                null, null, null, null, null, null, Instant.now().toString(), null);
    }

    public static OrderBookMessage unsubscribed() {
        return new OrderBookMessage(
                "unsubscribed", null, null, null,
                null, null, null, null, null, null, Instant.now().toString(), null);
    }

    public static OrderBookMessage error(String symbol, String reason) {
        return new OrderBookMessage(
                "error", symbol, null, null,
                null, null, null, null, null, null, Instant.now().toString(), reason);
    }

    private static List<DepthLevel> toLevels(
            List<OrderBookSnapshot.Level> levels, int depth) {
        int count = Math.min(Math.max(0, depth), levels.size());
        if (count == 0) {
            return List.of();
        }
        List<DepthLevel> result = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            OrderBookSnapshot.Level level = levels.get(i);
            result.add(new DepthLevel(level.price(), level.quantity(), level.orderCount()));
        }
        return result;
    }

    private static Instant instantOfMicros(long micros) {
        long seconds = Math.floorDiv(micros, 1_000_000L);
        long remainingMicros = Math.floorMod(micros, 1_000_000L);
        return Instant.ofEpochSecond(seconds, remainingMicros * 1_000L);
    }
}
