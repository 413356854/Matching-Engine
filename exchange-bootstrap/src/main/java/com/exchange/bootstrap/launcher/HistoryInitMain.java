package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.history.ConsoleTable;
import com.exchange.bootstrap.history.HistorySupport;
import com.exchange.history.HistoryReader;
import com.exchange.history.HistorySchema;
import com.exchange.history.QuestDbConfig;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;

/**
 * 历史库初始化：在项目专用 QuestDB 实例（默认 localhost:19000 / 18812 / 19009）上
 * 幂等建表与视图，并打印表清单与行数。
 *
 * <p>用法：{@code java ... com.exchange.bootstrap.Bootstrap --service=history-init}</p>
 */
public final class HistoryInitMain {

    private static final Logger LOG = System.getLogger(HistoryInitMain.class.getName());

    private HistoryInitMain() {
    }

    public static void main(String[] args) throws Exception {
        QuestDbConfig config = HistorySupport.config();
        System.out.println("history db : " + config.jdbcUrl() + "  (ilp " + config.host() + ":"
                + config.ilpPort() + ", http " + config.httpPort() + ")");
        System.out.println("enabled    : " + config.enabled() + ", symbols=" + config.symbols()
                + ", accounts=" + config.accounts());
        HistorySchema.ensure(config);
        try (HistoryReader reader = HistoryReader.open(config)) {
            System.out.println();
            System.out.println("tables:");
            ConsoleTable.print(reader.tables());
            System.out.println();
            System.out.println("row counts:");
            ConsoleTable.print(reader.counts());
        }
        LOG.log(Level.INFO, "history schema ready: {0}", config.jdbcUrl());
    }
}
