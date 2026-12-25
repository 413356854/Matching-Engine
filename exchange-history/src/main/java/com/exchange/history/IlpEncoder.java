package com.exchange.history;

import com.exchange.common.history.FundsFlowRecord;
import com.exchange.common.history.FundsOp;
import com.exchange.common.history.HistoryEvent;
import com.exchange.common.history.OrderHistoryRecord;
import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineAnchor;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;

/**
 * 把 {@link HistoryEvent} 编码成 QuestDB InfluxDB Line Protocol 文本。
 *
 * <p>约定：tag 只用低基数列（symbol / side / status / reason / account / op），
 * 高基数列（order_id、trade_id 等）一律作为 field，类型后缀 {@code i}=65 位整数，
 * {@code t}=时间戳（<b>微秒</b>，QuestDB 内部精度）。行尾时间戳为纳秒。</p>
 */
public final class IlpEncoder {

    /**
     * K 线锚点表的固定指定时间戳（微秒）。所有锚点行共用同一个 anchor_key，
     * 配合 {@code DEDUP UPSERT KEYS(anchor_key, symbol, bar_interval)} 实现按
     * {@code (symbol, interval)} 覆盖同一行（与 checkpoint 表用固定 ts 的思路一致）。
     */
    public static final long KLINE_ANCHOR_TS_MICROS = 1_700_000_000_000_000L;

    private final QuestDbConfig config;

    public IlpEncoder(QuestDbConfig config) {
        this.config = config;
    }

    public void encode(HistoryEvent event, StringBuilder out) {
        switch (event.kind) {
            case HistoryEvent.TRADE -> trade(event, out);
            case HistoryEvent.ORDER -> order(event, out);
            case HistoryEvent.REJECT -> reject(event, out);
            case HistoryEvent.FUNDS -> funds(event, out);
            default -> {
                // FLUSH 等控制事件不产生行
            }
        }
    }

    private void trade(HistoryEvent event, StringBuilder out) {
        encodeTrade(event.tradeId, event.symbolId, event.price, event.quantity, event.amount,
                event.takerOrderId, event.makerOrderId, event.takerSide, event.tsMicros, out);
    }

    /** 撮合成交历史：由 Order Slot 的成交专用流写入既有 {@code mf_trade} 表。 */
    public void encodeTradeHistory(TradeHistoryRecord record, StringBuilder out) {
        encodeTrade(record.tradeId(), record.symbolId(), record.price(), record.quantity(),
                record.amount(), record.takerOrderId(), record.makerOrderId(),
                record.takerSide(), record.executedAtMicros(), out);
    }

    private void encodeTrade(
            long tradeId, int symbolId, long price, long quantity, long amount,
            long takerOrderId, long makerOrderId, byte takerSide, long executedAtMicros,
            StringBuilder out) {
        out.append(HistoryTables.TRADE);
        tag(out, "symbol", config.symbolName(symbolId));
        tag(out, "taker_side", sideName(takerSide));
        out.append(" trade_id=").append(tradeId).append('i')
                .append(",price=").append(price).append('i')
                .append(",quantity=").append(quantity).append('i')
                .append(",amount=").append(amount).append('i')
                .append(",taker_order_id=").append(takerOrderId).append('i')
                .append(",maker_order_id=").append(makerOrderId).append('i');
        end(out, executedAtMicros);
    }

    private void order(HistoryEvent event, StringBuilder out) {
        out.append(HistoryTables.ORDER);
        tag(out, "symbol", config.symbolName(event.symbolId));
        tag(out, "side", sideName(event.side));
        tag(out, "status", statusName(event.status));
        out.append(" order_id=").append(event.orderId).append('i')
                .append(",user_id=").append(event.userId).append('i')
                .append(",price=").append(event.price).append('i')
                .append(",quantity=").append(event.quantity).append('i')
                .append(",filled_quantity=").append(event.filledQuantity).append('i')
                .append(",remaining_quantity=").append(event.remainingQuantity).append('i')
                .append(",updated_at=").append(event.updatedAtMicros).append('t');
        end(out, event.tsMicros);
    }

    private void reject(HistoryEvent event, StringBuilder out) {
        out.append(HistoryTables.REJECT);
        tag(out, "symbol", config.symbolName(event.symbolId));
        tag(out, "side", sideName(event.side));
        tag(out, "reason", reasonName(event.reason));
        out.append(" order_id=").append(event.orderId).append('i')
                .append(",user_id=").append(event.userId).append('i')
                .append(",price=").append(event.price).append('i')
                .append(",quantity=").append(event.quantity).append('i');
        end(out, event.tsMicros);
    }

    private void funds(HistoryEvent event, StringBuilder out) {
        encodeFundsFlow(event.eventId, event.userId, event.accountId, event.op,
                event.orderId, event.tradeId, event.amount,
                event.availableAfter, event.frozenAfter, event.tsMicros, out);
    }

    /** 账户资金流水：独立表 {@code mf_funds_flow}，仅由 Account 资金流水流写入。 */
    public void encodeFundsFlow(FundsFlowRecord record, StringBuilder out) {
        encodeFundsFlow(record.eventId(), record.userId(), record.accountId(), record.op(),
                record.orderId(), record.tradeId(), record.amount(),
                record.availableAfter(), record.frozenAfter(), record.occurredAtMicros(), out);
    }

    private void encodeFundsFlow(
            long eventId, long userId, int accountId, byte op,
            long orderId, long tradeId, long amount,
            long availableAfter, long frozenAfter, long occurredAtMicros,
            StringBuilder out) {
        out.append(HistoryTables.FUNDS_FLOW);
        tag(out, "account", config.accountName(accountId));
        tag(out, "op", FundsOp.name(op));
        out.append(" event_id=").append(eventId).append('i')
                .append(",user_id=").append(userId).append('i')
                .append(",order_id=").append(orderId).append('i')
                .append(",trade_id=").append(tradeId).append('i')
                .append(",amount=").append(amount).append('i')
                .append(",available_after=").append(availableAfter).append('i')
                .append(",frozen_after=").append(frozenAfter).append('i');
        end(out, occurredAtMicros);
    }

    /** 委托终态历史：独立表 {@code order_history}，仅由 Order Slot 的委托历史流写入。 */
    public void encodeOrderHistory(OrderHistoryRecord record, StringBuilder out) {
        out.append(HistoryTables.ORDER_HISTORY);
        tag(out, "symbol", config.symbolName(record.symbolId()));
        tag(out, "side", sideName(record.side()));
        tag(out, "status", statusName(record.status()));
        out.append(" order_id=").append(record.orderId()).append('i')
                .append(",user_id=").append(record.userId()).append('i')
                .append(",price=").append(record.price()).append('i')
                .append(",quantity=").append(record.quantity()).append('i')
                .append(",filled_quantity=").append(record.filledQuantity()).append('i')
                .append(",remaining_quantity=").append(record.remainingQuantity()).append('i')
                .append(",updated_at=").append(record.updatedAtMicros()).append('t');
        end(out, record.createdAtMicros());
    }

    /**
     * K 线快照：写入 {@code mf_kline}，指定时间戳为 bucket 起点（微秒 → 纳秒），
     * 按 {@code (bucket_start, symbol, bar_interval)} DEDUP 覆盖同一根 K 线。
     */
    public void encodeKline(Kline kline, long updatedAtMicros, StringBuilder out) {
        out.append(HistoryTables.KLINE);
        tag(out, "symbol", config.symbolName(kline.symbolId()));
        tag(out, "bar_interval", kline.interval().label());
        out.append(" symbol_id=").append(kline.symbolId()).append('i')
                .append(",open_price=").append(kline.openPrice()).append('i')
                .append(",high_price=").append(kline.highPrice()).append('i')
                .append(",low_price=").append(kline.lowPrice()).append('i')
                .append(",close_price=").append(kline.closePrice()).append('i')
                .append(",volume=").append(kline.volume()).append('i')
                .append(",amount=").append(kline.amount()).append('i')
                .append(",trade_count=").append(kline.tradeCount()).append('i')
                .append(",source_slot=").append(kline.sourceSlot()).append('i')
                .append(",source_position=").append(kline.sourcePosition()).append('i')
                .append(",updated_at=").append(updatedAtMicros).append('t');
        end(out, kline.bucketStartMicros());
    }

    /**
     * K 线锚点：写入 {@code mf_kline_anchor}，行时间戳固定为
     * {@link #KLINE_ANCHOR_TS_MICROS}，配合 DEDUP 键实现每 {@code (symbol, interval)} 一行。
     */
    public void encodeKlineAnchor(KlineAnchor anchor, long updatedAtMicros, StringBuilder out) {
        out.append(HistoryTables.KLINE_ANCHOR);
        tag(out, "symbol", config.symbolName(anchor.symbolId()));
        tag(out, "bar_interval", anchor.interval().label());
        out.append(" symbol_id=").append(anchor.symbolId()).append('i')
                .append(",bucket_start=").append(anchor.bucketStartMicros()).append('t')
                .append(",updated_at=").append(updatedAtMicros).append('t');
        end(out, KLINE_ANCHOR_TS_MICROS);
    }

    private static void tag(StringBuilder out, String key, String value) {
        out.append(',').append(key).append('=');
        escape(out, value);
    }

    private static void end(StringBuilder out, long tsMicros) {
        long micros = tsMicros > 0L ? tsMicros : System.currentTimeMillis() * 1_000L;
        out.append(' ').append(micros * 1_000L).append('\n');
    }

    /** ILP 转义：含逗号、空格、等号、引号或反斜杠时用双引号包裹并转义。 */
    static void escape(StringBuilder out, String value) {
        if (value == null || value.isEmpty()) {
            out.append("empty");
            return;
        }
        boolean quote = false;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == ',' || c == ' ' || c == '=' || c == '"' || c == '\\') {
                quote = true;
                break;
            }
        }
        if (!quote) {
            out.append(value);
            return;
        }
        out.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '"' || c == '\\') {
                out.append('\\');
            }
            out.append(c);
        }
        out.append('"');
    }

    static String sideName(byte code) {
        try {
            return Side.of(code).name();
        } catch (IllegalArgumentException e) {
            return "SIDE_" + code;
        }
    }

    static String statusName(byte code) {
        try {
            return OrderStatus.of(code).name();
        } catch (IllegalArgumentException e) {
            return "STATUS_" + code;
        }
    }

    static String reasonName(byte code) {
        try {
            return RejectReason.of(code).name();
        } catch (IllegalArgumentException e) {
            return "REASON_" + code;
        }
    }
}
