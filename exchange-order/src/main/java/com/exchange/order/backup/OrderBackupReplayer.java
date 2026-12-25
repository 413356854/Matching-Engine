package com.exchange.order.backup;

import com.exchange.common.backup.BackupAdminPort;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.history.HistorySink;
import com.exchange.common.routing.SlotRouter;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.order.entrust.AsyncAccountPort;
import com.exchange.order.entrust.OrderHistorySink;
import com.exchange.order.entrust.OrderResultSink;
import com.exchange.order.entrust.OrderService;
import com.exchange.order.entrust.TradeHistorySink;
import com.exchange.order.entrust.impl.OrderServiceImpl;
import com.exchange.order.slot.OrderSlotGrouping;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.WalRecord;
import com.exchange.wal.backup.BackupWalReplayer;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * Order 备份模式回放器：不消费/不产出任何 Aeron 消息，通过 admin 备份接口恢复历史内存记录，
 * 并从 WAL 目录加载已滚动的完整 WAL 文件顺序执行。
 *
 * <p>启动流程：</p>
 * <ol>
 *   <li>查询备份表最新记录（备份记录为内存备份 JSON 文件路径 + WAL 位点）；无记录从索引 0
 *       加载 WAL；有记录读取备份文件路径的明文 JSON 恢复 {@link OrderServiceImpl} 内存
 *       （委托记录 + matching 订单簿记录），再从备份位点继续加载；</li>
 *   <li>加载 WAL 文件前判断它是否最新文件，最新文件不加载，等待其滚动为非最新文件；</li>
 *   <li>decode 阶段严格校验序列号 +1、重复序列号内容一致放行/不一致抛双重序列号异常、
 *       断号抛异常；</li>
 *   <li>整文件 for 执行后，备份线程把当前内存记录写成备份目录下的明文 JSON 文件（xxx.json），
 *       再调度 admin 接口保存备份记录（备份文件路径）。</li>
 * </ol>
 *
 * <p>外部出口全部无副作用：</p>
 * <ul>
 *   <li>{@link AsyncAccountPort}：丢弃冻结/解冻/结算命令（冻结结果已记录在 Order WAL 的
 *       FREEZE_ACK 中，Account 状态由 Account 备份回放器独立重建）；</li>
 *   <li>{@link OrderResultSink}/{@link OrderHistorySink}/{@link TradeHistorySink}/
 *       {@link HistorySink}：全部丢弃，不写任何 Aeron 队列、Kafka 或历史存储。</li>
 * </ul>
 */
public final class OrderBackupReplayer implements AutoCloseable {

    private static final Logger LOG = System.getLogger(OrderBackupReplayer.class.getName());

    /** 跟随模式下无新可加载文件时的默认轮询间隔：20ms。 */
    public static final long DEFAULT_POLL_INTERVAL_NANOS = 20_000_000L;

    private static final AsyncAccountPort NOOP_ACCOUNT_PORT = new AsyncAccountPort() {
        @Override
        public void freeze(
                long userId, long orderId, long freezeId,
                int symbolId, int accountId, long amount) {
        }

        @Override
        public void release(long userId, long orderId, int accountId, long amount) {
        }

        @Override
        public void settleFill(
                long userId, long tradeId, long orderId,
                int debitAccountId, long debitAmount, int creditAccountId, long creditAmount) {
        }
    };

    private static final OrderResultSink NOOP_RESULT_SINK = (correlationId, result) -> {
    };

    private final Slot[] slots;
    private final long pollIntervalNanos;
    private volatile boolean running = true;
    private boolean following;

    public OrderBackupReplayer(
            Path walRoot,
            int slotCount,
            Map<Integer, OrderService.EngineSpec> engineSpecs,
            BackupAdminPort backupAdmin,
            Path backupDir) {
        this(walRoot, slotCount, engineSpecs, backupAdmin, backupDir,
                DEFAULT_POLL_INTERVAL_NANOS);
    }

    public OrderBackupReplayer(
            Path walRoot,
            int slotCount,
            Map<Integer, OrderService.EngineSpec> engineSpecs,
            BackupAdminPort backupAdmin,
            Path backupDir,
            long pollIntervalNanos) {
        if (walRoot == null) {
            throw new IllegalArgumentException("walRoot must not be null");
        }
        if (backupAdmin == null) {
            throw new IllegalArgumentException("backupAdmin must not be null");
        }
        if (backupDir == null) {
            throw new IllegalArgumentException("backupDir must not be null");
        }
        if (pollIntervalNanos < 0L) {
            throw new IllegalArgumentException(
                    "pollIntervalNanos must be >= 0: " + pollIntervalNanos);
        }
        SlotRouter.checkSlotCount(slotCount);
        List<Map<Integer, OrderService.EngineSpec>> grouped =
                OrderSlotGrouping.groupBySlot(engineSpecs, slotCount);
        this.pollIntervalNanos = pollIntervalNanos;
        this.slots = new Slot[slotCount];
        for (int slot = 0; slot < slotCount; slot++) {
            this.slots[slot] = new Slot(
                    slot, slotCount, walRoot, grouped.get(slot), backupAdmin, backupDir);
        }
    }

    public int slotCount() {
        return slots.length;
    }

    /**
     * 首次调用时从 admin 备份表加载历史备份记录恢复各 Slot 内存状态（幂等）。
     */
    public void restoreFromBackup() {
        for (Slot slot : slots) {
            slot.restoreFromBackup();
        }
    }

    /**
     * 同步恢复（首次调用时从 admin 加载历史备份记录）并加载所有当前非最新 WAL 文件，
     * 遇到最新文件即返回（不等待）；返回本次新执行的记录数。
     */
    public long replayAvailable() {
        long total = 0L;
        for (Slot slot : slots) {
            total += slot.replayAvailable();
        }
        return total;
    }

    /** 只处理指定 Order Slot 当前可加载的非最新 WAL 文件 / 首次恢复。 */
    public long replayAvailable(int slot) {
        checkSlot(slot);
        return slots[slot].replayAvailable();
    }

    /**
     * 启动后台跟随线程：持续检查 WAL 文件列表；待加载文件是最新文件时休眠等待其成为
     * 非最新文件后再加载。
     */
    public synchronized void startFollowing() {
        if (following) {
            return;
        }
        if (!running) {
            throw new IllegalStateException("order backup replayer is closed");
        }
        following = true;
        for (Slot slot : slots) {
            Thread thread = new Thread(
                    () -> follow(slot), "order-backup-slot-" + slot.slot + "-replay");
            thread.setDaemon(true);
            slot.follower = thread;
            thread.start();
        }
    }

    private void follow(Slot slot) {
        while (running) {
            try {
                long applied = slot.replayAvailable();
                if (applied == 0L) {
                    LockSupport.parkNanos(pollIntervalNanos);
                }
            } catch (RuntimeException e) {
                slot.failed = true;
                slot.lastError = e.toString();
                LOG.log(Level.ERROR,
                        "order backup slot " + slot.slot + " replay failed", e);
                return;
            }
        }
    }

    /** 该 Order Slot 的回放状态服务，可用于查询当前委托/盘口。 */
    public OrderService service(int slot) {
        checkSlot(slot);
        return slots[slot].service;
    }

    /** 该 Slot 已处理（含从备份恢复 + 新回放）的 WAL 记录数（重复放行记录不计）。 */
    public long handledCount(int slot) {
        checkSlot(slot);
        return slots[slot].worker.restoredRecords() + slots[slot].worker.appliedRecords();
    }

    /** 从最新备份 JSON 文件恢复的内存记录条数（委托记录 + 订单簿挂单记录）。 */
    public long restoredRecords(int slot) {
        checkSlot(slot);
        return slots[slot].worker.restoredRecords();
    }

    /** 本次运行新从 WAL 执行并已写备份文件的记录数。 */
    public long appliedRecords(int slot) {
        checkSlot(slot);
        return slots[slot].worker.appliedRecords();
    }

    /** 已调度 admin 成功新保存的备份记录（备份文件路径）数，每个处理的 WAL 文件一条。 */
    public long savedRecords(int slot) {
        checkSlot(slot);
        return slots[slot].worker.savedRecords();
    }

    /** decode 阶段发现并放行的重复序列号记录数。 */
    public long duplicateRecords(int slot) {
        checkSlot(slot);
        return slots[slot].worker.duplicateRecords();
    }

    /** 该 Slot 已回放到的 WAL 序列号。 */
    public long lastSequence(int slot) {
        checkSlot(slot);
        return slots[slot].worker.lastSequence();
    }

    public long newOrderCount(int slot) {
        checkSlot(slot);
        return slots[slot].newOrders.get();
    }

    public long cancelCount(int slot) {
        checkSlot(slot);
        return slots[slot].cancels.get();
    }

    public long freezeAckCount(int slot) {
        checkSlot(slot);
        return slots[slot].freezeAcks.get();
    }

    public long decodeErrors(int slot) {
        checkSlot(slot);
        return slots[slot].decodeErrors.get();
    }

    public boolean isFailed(int slot) {
        checkSlot(slot);
        return slots[slot].failed;
    }

    public String lastError(int slot) {
        checkSlot(slot);
        return slots[slot].lastError;
    }

    private void checkSlot(int slot) {
        if (slot < 0 || slot >= slots.length) {
            throw new IllegalArgumentException(
                    "invalid order slot: " + slot + " (slotCount=" + slots.length + ")");
        }
    }

    @Override
    public synchronized void close() {
        running = false;
        following = false;
        for (Slot slot : slots) {
            Thread follower = slot.follower;
            if (follower != null) {
                follower.interrupt();
                try {
                    follower.join(2_000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                slot.follower = null;
            }
            try {
                slot.service.close();
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING,
                        "order backup slot " + slot.slot + " failed to close service", e);
            }
        }
    }

    /** 单个 Order Slot 的 WAL 回放状态。 */
    private static final class Slot {

        final int slot;
        final int slotCount;
        final OrderServiceImpl service;
        final BackupWalReplayer worker;
        final AtomicLong newOrders = new AtomicLong();
        final AtomicLong cancels = new AtomicLong();
        final AtomicLong freezeAcks = new AtomicLong();
        final AtomicLong decodeErrors = new AtomicLong();
        volatile boolean failed;
        volatile String lastError;
        Thread follower;

        Slot(int slot, int slotCount, Path walRoot,
                Map<Integer, OrderService.EngineSpec> engineSpecs,
                BackupAdminPort backupAdmin, Path backupDir) {
            this.slot = slot;
            this.slotCount = slotCount;
            this.service = new OrderServiceImpl(
                    NOOP_ACCOUNT_PORT,
                    NOOP_RESULT_SINK,
                    engineSpecs,
                    HistorySink.NOOP,
                    OrderHistorySink.NOOP,
                    TradeHistorySink.NOOP);
            this.worker = new BackupWalReplayer(
                    walRoot, MessageWalKind.ORDER, BackupModule.ORDER, slot,
                    backupAdmin, this::apply, backupDir, new OrderBackupCodec(this.service));
        }

        synchronized long replayAvailable() {
            return worker.loadCompleteFiles();
        }

        synchronized void restoreFromBackup() {
            worker.restoreIfNeeded();
        }

        private void apply(WalRecord record) {
            OrderIngressCodec.Message message;
            try {
                message = OrderIngressCodec.decode(record.payload());
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.WARNING,
                        "order backup slot {0}: failed to decode WAL record sequence={1}",
                        slot, record.sequence(), e);
                return;
            }
            try {
                int symbolId = OrderIngressCodec.symbolId(message);
                if (SlotRouter.orderSlotByPair(symbolId, slotCount) != slot) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.WARNING,
                            "order backup slot {0}: symbolId={1} routes to another slot, "
                                    + "sequence={2}",
                            slot, symbolId, record.sequence());
                    return;
                }
                switch (message) {
                    case OrderIngressCodec.NewOrder newOrder -> {
                        newOrders.incrementAndGet();
                        service.submitAsync(newOrder.request(), newOrder.correlationId());
                    }
                    case OrderIngressCodec.Cancel cancel -> {
                        cancels.incrementAndGet();
                        service.cancelAsync(
                                cancel.orderId(), cancel.userId(),
                                cancel.symbolId(), cancel.correlationId());
                    }
                    case OrderIngressCodec.FreezeAck ack -> {
                        freezeAcks.incrementAndGet();
                        service.onFreezeAck(
                                ack.orderId(), ack.freezeId(), ack.userId(),
                                ack.symbolId(), ack.result());
                    }
                }
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.ERROR,
                        "order backup slot {0}: failed to apply WAL record sequence={1}",
                        slot, record.sequence(), e);
            }
        }
    }
}
