package com.exchange.account.event;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountEngine;
import com.exchange.account.settlement.SymbolAssets;
import com.exchange.common.market.Side;
import org.junit.jupiter.api.Test;

class AccountEventLoopTest {

    private AccountEngine engine() {
        SymbolAssets assets = new SymbolAssets(2, 2);
        assets.register(1, 0, 1);
        return new AccountEngine(16, 2, 2, assets, 512, 4_096);
    }

    @Test
    void dispatchesFreezeAndReleaseForItsSlot() {
        AccountEngine engine = engine();
        engine.deposit(2L, 0, 1_000L); // account 2 -> slot 0
        try (AccountEventLoop loop = new AccountEventLoop(engine, 0, 64)) {
            loop.start();
            assertThat(loop.tryPublishFreeze(2L, 1L, 11L, 0, 400L)).isTrue();
            assertThat(loop.awaitProcessed(1L, 5_000L)).isTrue();
            assertThat(engine.account(2L).frozen(0)).isEqualTo(400L);
            assertThat(engine.account(2L).available(0)).isEqualTo(600L);

            assertThat(loop.tryPublishRelease(2L, 1L)).isTrue();
            assertThat(loop.awaitProcessed(2L, 5_000L)).isTrue();
            assertThat(engine.account(2L).frozen(0)).isZero();
            assertThat(engine.account(2L).available(0)).isEqualTo(1_000L);
        }
    }

    @Test
    void queueFullReturnsFalse() {
        AccountEngine engine = engine();
        engine.deposit(2L, 0, 1_000L);
        AccountEventLoop loop = new AccountEventLoop(engine, 0, 8);
        try {
            for (int i = 0; i < 8; i++) {
                assertThat(loop.tryPublishFreeze(2L, i + 1L, i + 1L, 0, 1L)).isTrue();
            }
            assertThat(loop.tryPublishFreeze(2L, 99L, 99L, 0, 1L)).isFalse();
        } finally {
            loop.close();
        }
    }

    @Test
    void multiProducerOnSameSlotIsSerialized() throws Exception {
        AccountEngine engine = engine();
        engine.deposit(2L, 0, 1_000L);
        engine.deposit(4L, 0, 1_000L); // both accounts -> slot 0
        try (AccountEventLoop loop = new AccountEventLoop(engine, 0, 256)) {
            loop.start();
            Thread first = publisher(loop, 2L);
            Thread second = publisher(loop, 4L);
            first.start();
            second.start();
            first.join(5_000L);
            second.join(5_000L);

            assertThat(loop.awaitProcessed(200L, 10_000L)).isTrue();
            assertThat(engine.account(2L).frozen(0)).isEqualTo(1_000L);
            assertThat(engine.account(4L).frozen(0)).isEqualTo(1_000L);
            engine.assertInvariants();
        }
    }

    private static Thread publisher(AccountEventLoop loop, long accountId) {
        return new Thread(() -> {
            for (int i = 0; i < 100; i++) {
                long sequence = accountId * 1_000L + i;
                while (!loop.tryPublishFreeze(accountId, sequence, sequence, 0, 10L)) {
                    Thread.onSpinWait();
                }
            }
        });
    }

    @Test
    void parallelSlotsProcessIndependently() throws Exception {
        AccountEngine engine = engine();
        for (long accountId = 1; accountId <= 4; accountId++) {
            engine.deposit(accountId, 0, 10_000L);
        }
        try (AccountEventLoop slot0 = new AccountEventLoop(engine, 0, 128);
                AccountEventLoop slot1 = new AccountEventLoop(engine, 1, 128)) {
            slot0.start();
            slot1.start();
            // accounts 2,4 -> slot 0; accounts 1,3 -> slot 1
            Thread slot0Publisher = new Thread(() -> {
                for (int i = 1; i <= 50; i++) {
                    while (!slot0.tryPublishFreeze(2L, i, i, 0, 5L)) {
                        Thread.onSpinWait();
                    }
                    while (!slot0.tryPublishFreeze(4L, 1_000L + i, 1_000L + i, 0, 5L)) {
                        Thread.onSpinWait();
                    }
                }
            });
            Thread slot1Publisher = new Thread(() -> {
                for (int i = 1; i <= 50; i++) {
                    while (!slot1.tryPublishFreeze(1L, i, i, 0, 5L)) {
                        Thread.onSpinWait();
                    }
                    while (!slot1.tryPublishFreeze(3L, 1_000L + i, 1_000L + i, 0, 5L)) {
                        Thread.onSpinWait();
                    }
                }
            });
            slot0Publisher.start();
            slot1Publisher.start();
            slot0Publisher.join(5_000L);
            slot1Publisher.join(5_000L);
            assertThat(slot0.awaitProcessed(100L, 10_000L)).isTrue();
            assertThat(slot1.awaitProcessed(100L, 10_000L)).isTrue();
            assertThat(engine.account(2L).frozen(0)).isEqualTo(250L);
            assertThat(engine.account(4L).frozen(0)).isEqualTo(250L);
            assertThat(engine.account(1L).frozen(0)).isEqualTo(250L);
            assertThat(engine.account(3L).frozen(0)).isEqualTo(250L);
            engine.assertInvariants();
        }
    }
}