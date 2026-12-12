package com.exchange.bootstrap;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;

/**
 * Plain-Java service launcher skeleton. Real service wiring (Aeron media driver, WAL,
 * matching/account engines) is implemented in phase 5.
 */
public final class Bootstrap {

    private static final Logger LOG = System.getLogger(Bootstrap.class.getName());

    private Bootstrap() {
    }

    public static void main(String[] args) {
        String service = "all";
        for (String arg : args) {
            if (arg.startsWith("--service=")) {
                service = arg.substring("--service=".length());
            }
        }
        LOG.log(Level.INFO, "exchange-bootstrap skeleton, service={0}", service);
        LOG.log(Level.INFO, "phase 0: buildable skeleton only; launchers arrive in phase 5");
    }
}