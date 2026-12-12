package com.exchange.bootstrap.launcher;

import com.exchange.account.event.AccountEventLoop;
import com.exchange.account.partition.AccountEngine;
import com.exchange.account.settlement.SymbolAssets;
import com.exchange.bootstrap.config.ServiceConfig;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.CountDownLatch;

/** Account service launcher (event loops ready; Aeron RPC wiring is phase-5 follow-up). */
public final class AccountMain {

    private static final Logger LOG = System.getLogger(AccountMain.class.getName());

    private AccountMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("account");
        int slotCount = config.getInt("account.slot-count", 4);
        int eventLoopCapacity = config.getInt("account.event-loop-capacity", 65_536);
        SymbolAssets symbols = new SymbolAssets(4, 8);
        symbols.register(1, 0, 1);
        AccountEngine engine = new AccountEngine(4_096, 8, slotCount, symbols, 4_096, 131_072);
        AccountEventLoop[] loops = new AccountEventLoop[slotCount];
        for (int slot = 0; slot < slotCount; slot++) {
            loops[slot] = new AccountEventLoop(engine, slot, eventLoopCapacity);
            loops[slot].start();
        }
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            for (AccountEventLoop loop : loops) {
                loop.close();
            }
        }));
        LOG.log(Level.INFO, "account service ready: slots={0}", slotCount);
        new CountDownLatch(1).await();
    }
}