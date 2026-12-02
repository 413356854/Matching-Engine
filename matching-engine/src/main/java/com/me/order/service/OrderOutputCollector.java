package com.me.order.service;

import com.me.account.dto.TradeSettlementCommand;
import com.me.shared.event.MatchPairEvent;
import com.me.shared.order.OrderHistoryEvent;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 成交清算输出的批级收集器。
 *
 * <p>冻结回执的 clear 路径直接把撮合对 / 清算命令 / 历史事件追加到这里，避免每单新建
 * 3 个 List、{@code OrderMatchResult.copyOf} 和 assemble 阶段的二次 addAll 拷贝。
 *
 * <p>只由单个 ack handler 线程在批内使用，非线程安全；批结束后集合交给
 * {@code OrderOperationResult}（构造函数做一次批级 copy）。
 */
public final class OrderOutputCollector {

    private final Map<String, List<MatchPairEvent>> matchPairsBySymbol = new LinkedHashMap<>();
    private final List<TradeSettlementCommand> settlementCommands = new ArrayList<>();
    private final List<OrderHistoryEvent> historyEvents = new ArrayList<>();

    public void addMatchPair(String symbol, MatchPairEvent event) {
        if (event == null) {
            return;
        }
        matchPairsBySymbol.computeIfAbsent(symbol, ignored -> new ArrayList<>()).add(event);
    }

    public void addSettlements(List<TradeSettlementCommand> commands) {
        if (commands != null && !commands.isEmpty()) {
            settlementCommands.addAll(commands);
        }
    }

    public void addHistory(List<OrderHistoryEvent> events) {
        if (events != null && !events.isEmpty()) {
            historyEvents.addAll(events);
        }
    }

    public Map<String, List<MatchPairEvent>> matchPairsBySymbol() {
        return matchPairsBySymbol;
    }

    public List<TradeSettlementCommand> settlementCommands() {
        return settlementCommands;
    }

    public List<OrderHistoryEvent> historyEvents() {
        return historyEvents;
    }
}
