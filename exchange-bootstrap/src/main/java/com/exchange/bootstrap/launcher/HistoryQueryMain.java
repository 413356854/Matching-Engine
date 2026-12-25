package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.history.ConsoleTable;
import com.exchange.bootstrap.history.HistorySupport;
import com.exchange.history.HistoryReader;
import com.exchange.history.PgWireClient;
import com.exchange.history.QuestDbConfig;

/**
 * 历史库只读查询 CLI。
 *
 * <pre>
 * --counts                 各表行数（默认动作）
 * --tables                 表/视图清单
 * --trades[=SYMBOL]        最近成交
 * --orders=ACCOUNT_ID      某账户最近委托（含终态与更新时间）
 * --order-history=ACCOUNT_ID  某账户最近完结的委托历史（order_history）
 * --rejects=ACCOUNT_ID     某账户最近被拒委托
 * --funds=ACCOUNT_ID       某账户最近资金流水
 * --checkpoints            Aeron Archive 回放位点（aeron_checkpoint）
 * --klines=SYMBOL[:1m]     分钟级 K 线（1m/5m/15m/30m/1h/4h/1d）
 * --sql="select ..."       直接执行只读 SQL
 * --limit=N                行数上限（默认 20）
 * </pre>
 */
public final class HistoryQueryMain {

    private HistoryQueryMain() {
    }

    public static void main(String[] args) throws Exception {
        QuestDbConfig config = HistorySupport.config();
        int limit = argument(args, "--limit", 20);
        try (HistoryReader reader = HistoryReader.open(config)) {
            String sql = argument(args, "--sql", null);
            if (sql != null) {
                print(reader.query(sql));
                return;
            }
            if (has(args, "--tables")) {
                print(reader.tables());
                return;
            }
            if (has(args, "--checkpoints")) {
                print(reader.aeronCheckpoints());
                return;
            }
            String trades = argument(args, "--trades", null);
            if (trades != null) {
                print(reader.recentTrades(trades, limit));
                return;
            }
            String orders = argument(args, "--orders", null);
            if (orders != null) {
                print(reader.ordersOf(Long.parseLong(orders), limit));
                return;
            }
            String orderHistory = argument(args, "--order-history", null);
            if (orderHistory != null) {
                print(reader.orderHistoryOf(Long.parseLong(orderHistory), limit));
                return;
            }
            String rejects = argument(args, "--rejects", null);
            if (rejects != null) {
                print(reader.rejectsOf(Long.parseLong(rejects), limit));
                return;
            }
            String funds = argument(args, "--funds", null);
            if (funds != null) {
                print(reader.fundsFlowOf(Long.parseLong(funds), limit));
                return;
            }
            String klines = argument(args, "--klines", null);
            if (klines != null) {
                String symbol = klines;
                String interval = "1m";
                int colon = klines.indexOf(':');
                if (colon > 0) {
                    symbol = klines.substring(0, colon);
                    interval = klines.substring(colon + 1);
                }
                print(reader.klines(symbol, interval, limit));
                return;
            }
            print(reader.counts());
        }
    }

    private static void print(PgWireClient.ResultSet result) {
        ConsoleTable.print(result);
    }

    private static boolean has(String[] args, String name) {
        for (String arg : args) {
            if (arg.equals(name)) {
                return true;
            }
        }
        return false;
    }

    /** 支持 {@code --key=value} 与 {@code --key}（后者返回空串以表示“启用并使用默认”）。 */
    private static String argument(String[] args, String name, String defaultValue) {
        for (String arg : args) {
            if (arg.equals(name)) {
                return "";
            }
            if (arg.startsWith(name + "=")) {
                return arg.substring(name.length() + 1);
            }
        }
        return defaultValue;
    }

    private static int argument(String[] args, String name, int defaultValue) {
        String raw = argument(args, name, null);
        return raw == null || raw.isEmpty() ? defaultValue : Integer.parseInt(raw);
    }
}
