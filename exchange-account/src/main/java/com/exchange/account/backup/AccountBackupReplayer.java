package com.exchange.account.backup;

import com.exchange.account.partition.AccountEngine;
import com.exchange.account.partition.AccountPartitions;
import com.exchange.common.backup.BackupAdminPort;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.routing.SlotRouter;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.WalRecord;
import com.exchange.wal.backup.BackupWalReplayer;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * Account 备份模式回放器：不消费/不产出任何 Aeron 消息，通过 admin 备份接口恢复历史内存记录，
 * 并从 WAL 目录加载已滚动的完整 WAL 文件顺序执行。
 *
 * <p>启动流程与 Order 备份回放一致：查询备份表最新记录（内存备份 JSON 文件路径 + WAL 位点）
 * → 无记录从索引 0 加载 WAL；有记录读取备份文件路径的明文 JSON 恢复 {@link AccountEngine}
 * 余额记录，再从备份位点继续；加载前判断待加载文件不是最新文件，否则等待其滚动；decode
 * 阶段检查序列号 +1、重复序列号内容一致放行/不一致抛双重序列号异常、断号抛异常；整文件
 * for 执行后，备份线程把余额记录集写成备份目录下的明文 JSON 文件（xxx.json），再调度 admin
 * 接口保存备份记录（备份文件路径）。</p>
 *
 * <p>每个 Account Slot 按 WAL 顺序执行 FREEZE/RELEASE/SETTLE_FILL/DEPOSIT，重建账户余额
 * 状态；与生产 Account Slot Worker 相比只丢弃所有回执与资金流水出口（冻结回执
 * FREEZE_ACK、充值回执 DepositAck、资金流水 FundsFlowSink），不修改任何余额语义。
 * 调用方传入的 {@link AccountPartitions} 在备份模式下应使用
 * {@link com.exchange.account.FundsFlowSink#NOOP} 资金流水出口；{@code AccountEngine}
 * 的持久化 eventSequence 在 NOOP 出口下同样按成功命令推进，并随备份 JSON 的
 * {@code eventSequence} 保存/恢复，因此备份模式重放出的流水水位与生产一致。</p>
 */
public final class AccountBackupReplayer implements AutoCloseable {

    private static final Logger LOG = System.getLogger(AccountBackupReplayer.class.getName());

    /** 跟随模式下无新可加载文件时的默认轮询间隔：20ms。 */
    public static final long DEFAULT_POLL_INTERVAL_NANOS = 20_000_000L;

    private final AccountPartitions partitions;
    private final Slot[] slots;
    private final long pollIntervalNanos;
    private volatile boolean running = true;
    private boolean following;

    public AccountBackupReplayer(
            Path walRoot, AccountPartitions partitions, BackupAdminPort backupAdmin,
            Path backupDir) {
        this(walRoot, partitions, backupAdmin, backupDir, DEFAULT_POLL_INTERVAL_NANOS);
    }

    public AccountBackupReplayer(
            Path walRoot,
            AccountPartitions partitions,
            BackupAdminPort backupAdmin,
            Path backupDir,
            long pollIntervalNanos) {
        if (walRoot == null) {
            throw new IllegalArgumentException("walRoot must not be null");
        }
        if (partitions == null) {
            throw new IllegalArgumentException("partitions must not be null");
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
        this.partitions = partitions;
        this.pollIntervalNanos = pollIntervalNanos;
        int slotCount = partitions.slotCount();
        this.slots = new Slot[slotCount];
        for (int slot = 0; slot < slotCount; slot++) {
            this.slots[slot] = new Slot(
                    slot, slotCount, walRoot, partitions.engine(slot),
                    partitions.accountCount(), backupAdmin, backupDir);
        }
    }

    public int slotCount() {
        return slots.length;
    }

    public AccountPartitions partitions() {
        return partitions;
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

    /** 只处理指定 Account Slot 当前可加载的非最新 WAL 文件 / 首次恢复。 */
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
            throw new IllegalStateException("account backup replayer is closed");
        }
        following = true;
        for (Slot slot : slots) {
            Thread thread = new Thread(
                    () -> follow(slot), "account-backup-slot-" + slot.slot + "-replay");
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
                        "account backup slot " + slot.slot + " replay failed", e);
                return;
            }
        }
    }

    /** 该 Slot 已处理（含从备份恢复 + 新回放）的 WAL 记录数（重复放行记录不计）。 */
    public long handledCount(int slot) {
        checkSlot(slot);
        return slots[slot].worker.restoredRecords() + slots[slot].worker.appliedRecords();
    }

    /** 从最新备份 JSON 文件恢复的内存记录条数（余额记录）。 */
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

    public long freezeCount(int slot) {
        checkSlot(slot);
        return slots[slot].freezes.get();
    }

    public long releaseCount(int slot) {
        checkSlot(slot);
        return slots[slot].releases.get();
    }

    public long settleCount(int slot) {
        checkSlot(slot);
        return slots[slot].settlements.get();
    }

    public long depositCount(int slot) {
        checkSlot(slot);
        return slots[slot].deposits.get();
    }

    public long decodeErrors(int slot) {
        checkSlot(slot);
        return slots[slot].decodeErrors.get();
    }

    /** 该 Slot 已回放到的 WAL 序列号。 */
    public long lastSequence(int slot) {
        checkSlot(slot);
        return slots[slot].worker.lastSequence();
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
                    "invalid account slot: " + slot + " (slotCount=" + slots.length + ")");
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
        }
    }

    /** 单个 Account Slot 的 WAL 回放状态。 */
    private static final class Slot {

        final int slot;
        final int slotCount;
        final AccountEngine engine;
        final int accountCount;
        final BackupWalReplayer worker;
        final AtomicLong freezes = new AtomicLong();
        final AtomicLong releases = new AtomicLong();
        final AtomicLong settlements = new AtomicLong();
        final AtomicLong deposits = new AtomicLong();
        final AtomicLong decodeErrors = new AtomicLong();
        volatile boolean failed;
        volatile String lastError;
        Thread follower;

        Slot(int slot, int slotCount, Path walRoot,
                AccountEngine engine, int accountCount,
                BackupAdminPort backupAdmin, Path backupDir) {
            this.slot = slot;
            this.slotCount = slotCount;
            this.engine = engine;
            this.accountCount = accountCount;
            this.worker = new BackupWalReplayer(
                    walRoot, MessageWalKind.ACCOUNT, BackupModule.ACCOUNT, slot,
                    backupAdmin, this::apply, backupDir, new AccountBackupCodec(engine));
        }

        synchronized long replayAvailable() {
            return worker.loadCompleteFiles();
        }

        synchronized void restoreFromBackup() {
            worker.restoreIfNeeded();
        }

        private void apply(WalRecord record) {
            AccountCommandCodec.Command command;
            try {
                command = AccountCommandCodec.decode(record.payload());
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.WARNING,
                        "account backup slot {0}: failed to decode WAL record sequence={1}",
                        slot, record.sequence(), e);
                return;
            }
            try {
                long userId = AccountCommandCodec.userId(command);
                if (SlotRouter.accountSlot(userId, slotCount) != slot) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.WARNING,
                            "account backup slot {0}: userId={1} routes to another slot, "
                                    + "sequence={2}",
                            slot, userId, record.sequence());
                    return;
                }
                switch (command) {
                    case AccountCommandCodec.Freeze freeze -> {
                        freezes.incrementAndGet();
                        engine.freeze(
                                freeze.userId(),
                                freeze.orderId(),
                                freeze.accountId(),
                                freeze.amount());
                    }
                    case AccountCommandCodec.Release release -> {
                        releases.incrementAndGet();
                        engine.release(
                                release.userId(),
                                release.orderId(),
                                release.accountId(),
                                release.amount());
                    }
                    case AccountCommandCodec.SettleFill settleFill -> {
                        settlements.incrementAndGet();
                        engine.settle(
                                settleFill.userId(),
                                settleFill.tradeId(),
                                settleFill.orderId(),
                                settleFill.debitAccountId(),
                                settleFill.debitAmount(),
                                settleFill.creditAccountId(),
                                settleFill.creditAmount());
                    }
                    case AccountCommandCodec.Deposit deposit -> {
                        deposits.incrementAndGet();
                        applyDeposit(deposit);
                    }
                }
            } catch (RuntimeException e) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.ERROR,
                        "account backup slot {0}: failed to apply WAL record sequence={1}",
                        slot, record.sequence(), e);
            }
        }

        /** 与 AeronAccountServer.handleDeposit 相同的参数校验与异常语义，仅不产出回执。 */
        private void applyDeposit(AccountCommandCodec.Deposit deposit) {
            int accountId = deposit.accountId();
            if (accountId < 0 || accountId >= accountCount
                    || deposit.userId() <= 0L || deposit.amount() <= 0L) {
                return;
            }
            try {
                engine.deposit(deposit.userId(), accountId, deposit.amount());
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING,
                        "account backup slot {0}: deposit failed for userId={1}",
                        slot, deposit.userId(), e);
            }
        }
    }
}
