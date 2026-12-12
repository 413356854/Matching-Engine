package com.exchange.bootstrap;

import com.exchange.bootstrap.launcher.AccountMain;
import com.exchange.bootstrap.launcher.AeronDriverMain;
import com.exchange.bootstrap.launcher.DevAllMain;
import com.exchange.bootstrap.launcher.GatewayMain;
import com.exchange.bootstrap.launcher.MarketDataMain;
import com.exchange.bootstrap.launcher.OrderMain;
import com.exchange.bootstrap.launcher.ShadowMain;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;

/** Plain-Java service launcher dispatcher. */
public final class Bootstrap {

    private static final Logger LOG = System.getLogger(Bootstrap.class.getName());

    private Bootstrap() {
    }

    public static void main(String[] args) throws Exception {
        String service = "dev";
        for (String arg : args) {
            if (arg.startsWith("--service=")) {
                service = arg.substring("--service=".length());
            }
        }
        LOG.log(Level.INFO, "exchange-bootstrap starting service={0}", service);
        switch (service) {
            case "dev", "all" -> DevAllMain.main(args);
            case "driver" -> AeronDriverMain.main(args);
            case "gateway" -> GatewayMain.main(args);
            case "order" -> OrderMain.main(args);
            case "account" -> AccountMain.main(args);
            case "shadow" -> ShadowMain.main(args);
            case "marketdata" -> MarketDataMain.main(args);
            default -> LOG.log(Level.ERROR, "unknown service: {0}", service);
        }
    }
}