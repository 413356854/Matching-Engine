package com.me.order.service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * 委托模块按交易对 + 操作维度拆分的批次锁。
 *
 * <p>每个 symbol 两把公平可重入锁：
 * <ul>
 *   <li><b>insert</b>：下单入口（order-command）使用。只做 {@code orders.put} 插入新委托、
 *       分配序号并生成冻结命令，不读写订单簿；</li>
 *   <li><b>update</b>：冻结回执（freeze-ack）与撤单使用。只对已存在的委托做
 *       {@code orders.compute/remove}，并更新对应订单簿。</li>
 * </ul>
 *
 * <p><b>insert 与 update 对同一 symbol 可以并行</b>：两条路径只共享
 * {@link java.util.concurrent.ConcurrentHashMap} 委托表，但访问的 orderId 不相交
 * （insert 只新增键、update 只更新 / 删除既有键），订单簿也只由 update 路径访问。
 * 同一维度仍按 symbol 串行：两个 order-command consumer 可能同时处理同一 symbol；
 * freeze-ack 与撤单也要互斥。
 *
 * <p>快照<b>只取全部 insert 锁</b>（按 symbol 升序）挡住新委托；update 路径不再冻结，
 * 由 {@code SnapshotService} 监控链路两端序号相等（{@code order.sendFreezeSeq ==
 * account.recvFreezeSeq} 且 {@code account.sendFreezeAckSeq == order.recvFreezeAckSeq}）
 * 且下游队列为空来判定静止点。业务路径只取单一维度，不会形成锁环。
 */
@Component
public class OrderSymbolLocks {

    private final ConcurrentHashMap<String, ReentrantLock> insertLocks;
    private final ConcurrentHashMap<String, ReentrantLock> updateLocks;

    @Autowired
    public OrderSymbolLocks(OrderConfigCache configCache) {
        this(configCache.symbols());
    }

    public OrderSymbolLocks(Collection<String> symbols) {
        int size = symbols == null ? 0 : symbols.size();
        this.insertLocks = new ConcurrentHashMap<>(Math.max(1, size));
        this.updateLocks = new ConcurrentHashMap<>(Math.max(1, size));
        if (symbols != null) {
            for (String symbol : symbols) {
                String key = normalize(symbol);
                insertLocks.put(key, new ReentrantLock(true));
                updateLocks.put(key, new ReentrantLock(true));
            }
        }
    }

    /** 下单入口（纯 insert）使用的 symbol 锁。 */
    public ReentrantLock insertLockFor(String symbol) {
        return insertLocks.computeIfAbsent(normalize(symbol),
                ignored -> new ReentrantLock(true));
    }

    /** 本批下单涉及的 symbol insert 锁，按 symbol 升序返回。 */
    public List<ReentrantLock> insertLocksFor(Collection<String> symbols) {
        return locksFor(insertLocks, symbols);
    }

    /** 冻结回执 / 撤单（纯 update）使用的 symbol 锁。 */
    public ReentrantLock updateLockFor(String symbol) {
        return updateLocks.computeIfAbsent(normalize(symbol),
                ignored -> new ReentrantLock(true));
    }

    /** 本批回执 / 撤单涉及的 symbol update 锁，按 symbol 升序返回。 */
    public List<ReentrantLock> updateLocksFor(Collection<String> symbols) {
        return locksFor(updateLocks, symbols);
    }

    /**
     * 快照用：按 symbol 升序返回全部 insert 锁（只冻结 insert 维度）。
     *
     * <p>update 路径不在这里冻结：快照通过「下游队列为空 + sendFreezeSeq ==
     * recvFreezeAckSeq」监控 update 静止点，避免备份期间长时间阻塞 freeze-ack / 撤单。
     */
    public List<ReentrantLock> insertLocks() {
        TreeSet<String> ordered = new TreeSet<>(insertLocks.keySet());
        List<ReentrantLock> result = new ArrayList<>(ordered.size());
        for (String symbol : ordered) {
            result.add(insertLockFor(symbol));
        }
        return result;
    }

    private static List<ReentrantLock> locksFor(
            ConcurrentHashMap<String, ReentrantLock> locks, Collection<String> symbols) {
        if (symbols == null || symbols.isEmpty()) {
            return List.of();
        }
        TreeSet<String> ordered = new TreeSet<>();
        for (String symbol : symbols) {
            ordered.add(normalize(symbol));
        }
        List<ReentrantLock> result = new ArrayList<>(ordered.size());
        for (String symbol : ordered) {
            result.add(locks.computeIfAbsent(symbol, ignored -> new ReentrantLock(true)));
        }
        return result;
    }

    private static String normalize(String symbol) {
        return symbol == null ? "" : symbol.strip().toUpperCase(Locale.ROOT);
    }
}
