package com.exchange.bootstrap;

import com.exchange.bootstrap.launcher.AccountMain;
import com.exchange.bootstrap.launcher.GatewayMain;
import com.exchange.bootstrap.launcher.HistoryMain;
import com.exchange.bootstrap.launcher.HistoryInitMain;
import com.exchange.bootstrap.launcher.HistoryQueryMain;
import com.exchange.bootstrap.launcher.MarketDataMain;
import com.exchange.bootstrap.launcher.OrderMain;
import com.exchange.bootstrap.launcher.ShadowMain;
import com.exchange.bootstrap.launcher.WalMain;
import com.exchange.bootstrap.launcher.WebSocketMain;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;

/** Plain-Java service launcher dispatcher. */
public final class Bootstrap {

    private static final Logger LOG = System.getLogger(Bootstrap.class.getName());

    private Bootstrap() {
    }

    public static void main(String[] args) throws Exception {
        String service = null;
        String mode = null;
        for (String arg : args) {
            if (arg.startsWith("--service=")) {
                service = arg.substring("--service=".length());
            } else if (arg.startsWith("--mode=")) {
                mode = arg.substring("--mode=".length());
            }
        }
        if (mode != null) {
            // 允许启动命令传 --mode=backup，覆盖配置文件中的 service.mode。
            System.setProperty("service.mode", mode);
        }
        if (service == null) {
            LOG.log(Level.ERROR, "missing --service=<service>");
            return;
        }
        LOG.log(Level.INFO, "exchange-bootstrap starting service={0}", service);
        switch (service) {
            case "wal" -> WalMain.main(args);
            case "gateway" -> GatewayMain.main(args);
            case "order" -> OrderMain.main(args);
            case "account" -> AccountMain.main(args);
            case "shadow" -> ShadowMain.main(args);
            case "marketdata" -> MarketDataMain.main(args);
            case "websocket" -> WebSocketMain.main(args);
            case "history-init" -> HistoryInitMain.main(args);
            case "history-query" -> HistoryQueryMain.main(args);
            case "history" -> HistoryMain.main(args);
            default -> LOG.log(Level.ERROR, "unknown service: {0}", service);
        }
    }
}
