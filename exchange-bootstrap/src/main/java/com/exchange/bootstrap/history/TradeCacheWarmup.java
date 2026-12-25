package com.exchange.bootstrap.history;

import com.exchange.common.market.Side;
import com.exchange.history.HistoryTradeItem;
import com.exchange.history.HistoryTradePage;
import com.exchange.history.HistoryTradeQuery;
import com.exchange.history.HistoryTradeQueryService;
import com.exchange.history.QuestDbConfig;
import com.exchange.marketdata.trade.RecentTradeCache;
import com.exchange.marketdata.trade.TradeRecord;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 最近成交缓存启动预热：从 QuestDB {@code mf_trade} 为每个配置交易对加载最新
 * {@value RecentTradeCache#CAPACITY} 笔成交填入 {@link RecentTradeCache}
 * （移植自 Matching Engine 行情模块 RecentTradeCache 的启动预热逻辑）。
 *
 * <p>在后台守护线程执行，QuestDB 未启用时直接跳过；查询失败只记录警告，不阻塞服务启动，
 * 缓存随后由实时成交流继续填充。</p>
 */
public final class TradeCacheWarmup {

    private TradeCacheWarmup() {
    }

    /** 异步预热（QuestDB 未启用或无交易对映射时立即返回）。 */
    public static void warmAsync(
            RecentTradeCache cache, QuestDbConfig questDb, Logger log) {
        if (cache == null || questDb == null || !questDb.enabled()
                || questDb.symbols().isEmpty()) {
            return;
        }
        Thread thread = new Thread(
                () -> warm(cache, questDb, questDb.symbols(), log), "recent-trade-warmup");
        thread.setDaemon(true);
        thread.start();
    }

    static void warm(
            RecentTradeCache cache,
            QuestDbConfig questDb,
            Map<Integer, String> symbols,
            Logger log) {
        HistoryTradeQueryService queryService = new HistoryTradeQueryService(questDb);
        for (Map.Entry<Integer, String> entry : symbols.entrySet()) {
            int symbolId = entry.getKey();
            String symbol = entry.getValue();
            if (symbolId <= 0 || symbol == null || symbol.isBlank()) {
                continue;
            }
            try {
                HistoryTradeQuery query = new HistoryTradeQuery(
                        HistoryTradeQuery.Scope.ADMIN,
                        0L,
                        null,
                        null,
                        symbol.strip(),
                        null,
                        null,
                        0,
                        RecentTradeCache.CAPACITY);
                HistoryTradePage page = queryService.query(query);
                List<TradeRecord> newestFirst = new ArrayList<>(page.items().size());
                for (HistoryTradeItem item : page.items()) {
                    newestFirst.add(new TradeRecord(
                            item.tradeId(),
                            symbolId,
                            item.price(),
                            item.quantity(),
                            item.amount(),
                            sideCode(item.takerSide()),
                            item.executedAtMicros()));
                }
                cache.warmUp(symbolId, newestFirst);
            } catch (RuntimeException ex) {
                log.log(Level.WARNING,
                        "recent trade cache warm-up skipped for symbolId=" + symbolId
                                + " symbol=" + symbol + ": " + ex, ex);
            }
        }
    }

    private static byte sideCode(String side) {
        if ("BUY".equalsIgnoreCase(side)) {
            return Side.BUY.code();
        }
        if ("SELL".equalsIgnoreCase(side)) {
            return Side.SELL.code();
        }
        return (byte) -1;
    }
}
