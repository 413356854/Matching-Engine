package com.me.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.order.service.OrderSymbolLocks;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.Test;

/** insert / update 两个锁维度：同 symbol 独立，同维度稳定，快照顺序固定。 */
class OrderSymbolLocksTest {

    @Test
    void insertAndUpdateLocksAreIndependentPerSymbol() {
        OrderSymbolLocks locks = new OrderSymbolLocks(List.of("BTC-USDT", "ETH-USDT"));
        ReentrantLock insert = locks.insertLockFor("btc-usdt");
        ReentrantLock update = locks.updateLockFor("BTC-USDT");

        assertNotSame(insert, update);
        assertSame(insert, locks.insertLockFor("BTC-USDT"));
        assertSame(update, locks.updateLockFor("btc-usdt"));

        List<ReentrantLock> all = locks.insertLocks();
        assertEquals(2, all.size());
        // 快照只冻结 insert：symbol 升序，update 锁不在列表里。
        assertSame(locks.insertLockFor("BTC-USDT"), all.get(0));
        assertSame(locks.insertLockFor("ETH-USDT"), all.get(1));
        assertTrue(all.stream().noneMatch(lock -> lock == locks.updateLockFor("BTC-USDT")));
    }

    @Test
    void sameSymbolInsertAndUpdateDoNotBlockEachOther() throws InterruptedException {
        OrderSymbolLocks locks = new OrderSymbolLocks(List.of("BTC-USDT"));
        ReentrantLock insert = locks.insertLockFor("BTC-USDT");
        ReentrantLock update = locks.updateLockFor("BTC-USDT");

        insert.lock();
        try {
            assertTrue(update.tryLock(), "update must not wait for insert on the same symbol");
            update.unlock();
            // 同一维度仍然互斥：别的线程拿不到已持有的 insert 锁。
            java.util.concurrent.atomic.AtomicBoolean acquired =
                    new java.util.concurrent.atomic.AtomicBoolean(true);
            Thread contender = new Thread(
                    () -> acquired.set(locks.insertLockFor("BTC-USDT").tryLock()));
            contender.start();
            contender.join();
            assertTrue(!acquired.get(), "same-dimension insert lock must be exclusive");
        } finally {
            insert.unlock();
        }
    }

    @Test
    void updateLocksForReturnsSortedDistinctLocks() {
        OrderSymbolLocks locks = new OrderSymbolLocks(List.of("BTC-USDT", "ETH-USDT"));
        List<ReentrantLock> ordered = locks.updateLocksFor(List.of("ETH-USDT", "BTC-USDT",
                "eth-usdt"));
        assertEquals(2, ordered.size());
        assertSame(locks.updateLockFor("BTC-USDT"), ordered.get(0));
        assertSame(locks.updateLockFor("ETH-USDT"), ordered.get(1));
    }
}
