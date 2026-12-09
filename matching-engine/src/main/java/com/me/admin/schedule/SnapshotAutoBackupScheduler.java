package com.me.admin.schedule;

import com.me.snapshot.SnapshotInProgressException;
import com.me.snapshot.SnapshotScheduleProperties;
import com.me.snapshot.SnapshotService;
import com.me.snapshot.SnapshotUnavailableException;
import com.me.snapshot.dto.SnapshotResult;
import com.me.snapshot.recovery.RecoveryState;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * admin 模块的自动备份定时任务：每隔 {@code app.snapshot.schedule.interval}（默认 8 小时）
 * 调用一次 {@link SnapshotService#createSnapshot()}。
 *
 * <h2>为什么不用 {@code @Scheduled}</h2>
 * 一次快照会阻塞等待入口锁、内部链路排空、committer flush 和序列号 WAL 追平，最长到
 * {@code app.snapshot.drain-timeout-ms}（默认 120s）。项目里的 {@code @Scheduled}
 * 共用 Spring 默认的单线程调度器（WebSocket 盘口推送每 500ms、交易 ack 扫描每 1s），
 * 快照跑在上面会让盘口推送和 ack 超时扫描一起停摆。这里使用独立的单线程
 * {@link ScheduledExecutorService}，与 WebSocket / 撮合链路完全隔离。
 *
 * <h2>启动顺序</h2>
 * {@link SmartLifecycle} phase=200，晚于恢复（10）、committer（50）和 consumer（100）。
 * 因此调度开始时快照恢复已经结束、consumer 也已就绪；{@code initial-delay} 从这时开始
 * 计时，首次自动备份默认在进程启动完成 1 分钟后执行。
 *
 * <h2>失败语义</h2>
 * 自动备份是旁路能力：并发快照、恢复未完成、引擎 fatal、排空超时、元数据写库失败都
 * 只记录状态和日志，不向上抛、不影响下一次调度。任务内部兜住所有异常，避免
 * {@code scheduleWithFixedDelay} 在任务抛异常后取消后续执行。
 *
 * <p>单实例前提与快照本身一致：每个实例只会备份自己的内存状态。
 */
@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class SnapshotAutoBackupScheduler implements SmartLifecycle {

    /** 管理端展示用的最近一次执行结果。 */
    public static final String OUTCOME_SUCCESS = "SUCCESS";
    public static final String OUTCOME_FAILED = "FAILED";
    public static final String OUTCOME_SKIPPED = "SKIPPED";

    private static final Logger log = LoggerFactory.getLogger(SnapshotAutoBackupScheduler.class);
    private static final long STOP_TIMEOUT_SECONDS = 5L;

    private final SnapshotService snapshotService;
    private final SnapshotScheduleProperties properties;
    private final RecoveryState recoveryState;

    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicBoolean backupRunning = new AtomicBoolean();
    private final AtomicLong runCount = new AtomicLong();
    private final AtomicReference<RunRecord> lastRun =
            new AtomicReference<>(RunRecord.none());

    private volatile ScheduledExecutorService executor;
    private volatile ScheduledFuture<?> scheduled;
    private volatile Instant nextRunAt;

    public SnapshotAutoBackupScheduler(SnapshotService snapshotService,
                                       SnapshotScheduleProperties properties,
                                       RecoveryState recoveryState) {
        this.snapshotService = snapshotService;
        this.properties = properties;
        this.recoveryState = recoveryState;
    }

    /**
     * 管理端只读状态。字段都是上一次成功 / 失败 / 跳过后的快照，随时可从 HTTP 线程读取。
     */
    public SnapshotAutoBackupStatus status() {
        RunRecord record = lastRun.get();
        return new SnapshotAutoBackupStatus(
                properties.enabled(),
                running.get(),
                backupRunning.get(),
                properties.interval().toSeconds(),
                properties.initialDelay().toSeconds(),
                runCount.get(),
                instantText(nextRunAt),
                instantText(record.startedAt()),
                instantText(record.finishedAt()),
                record.outcome(),
                record.backupId(),
                record.durationMillis(),
                record.error());
    }

    /**
     * 执行一次自动备份。由调度线程调用；测试也可以直接调用，不会睡到下一个周期。
     *
     * <p>包级可见：外部只能通过定时器触发，避免管理端绕过 {@link SnapshotService}
     * 的并发限制。
     */
    void runOnce() {
        runCount.incrementAndGet();
        Instant startedAt = Instant.now();
        boolean acquired = backupRunning.compareAndSet(false, true);
        try {
            if (!acquired) {
                finishSkipped(startedAt, "another snapshot is already running");
                return;
            }
            if (!recoveryState.isReady()) {
                finishSkipped(startedAt, "engine is still recovering from a snapshot");
                return;
            }

            log.info("snapshot auto backup started");
            SnapshotResult result = snapshotService.createSnapshot();
            lastRun.set(RunRecord.success(startedAt, Instant.now(),
                    result.backupId(), result.durationMillis()));
            log.info("snapshot auto backup finished: backupId={}, path={}, duration={}ms",
                    result.backupId(), result.path(), result.durationMillis());
        } catch (SnapshotInProgressException e) {
            String message = messageOf(e, "another snapshot is already running");
            finishSkipped(startedAt, message);
            log.warn("snapshot auto backup skipped: {}", message);
        } catch (SnapshotUnavailableException e) {
            String message = messageOf(e, "snapshot is unavailable");
            finishFailed(startedAt, message);
            // 引擎 fatal / 排空超时 / 元数据写库失败都是可恢复的运行态问题，
            // 只告警，不影响后续周期；下一轮仍会重试。
            log.warn("snapshot auto backup unavailable: {}", message);
        } catch (RuntimeException e) {
            finishFailed(startedAt, messageOf(e, e.getClass().getSimpleName()));
            log.error("snapshot auto backup failed", e);
        } finally {
            if (acquired) {
                backupRunning.set(false);
            }
            nextRunAt = Instant.now().plus(properties.interval());
        }
    }

    private void finishSkipped(Instant startedAt, String reason) {
        lastRun.set(RunRecord.skipped(startedAt, Instant.now(), reason));
    }

    private void finishFailed(Instant startedAt, String reason) {
        lastRun.set(RunRecord.failure(startedAt, Instant.now(), reason));
    }

    private static String messageOf(RuntimeException error, String fallback) {
        String message = error.getMessage();
        return message == null || message.isBlank() ? fallback : message;
    }

    private static String instantText(Instant instant) {
        return instant == null ? null : instant.toString();
    }

    // ------------------------------------------------------------------
    // SmartLifecycle
    // ------------------------------------------------------------------

    @Override
    public void start() {
        if (!properties.enabled()) {
            log.info("snapshot auto backup is disabled (app.snapshot.schedule.enabled=false)");
            return;
        }
        if (!running.compareAndSet(false, true)) {
            return;
        }

        Duration interval = properties.interval();
        Duration initialDelay = properties.initialDelay();
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "snapshot-auto-backup");
            thread.setDaemon(true);
            return thread;
        });
        executor = scheduler;
        nextRunAt = Instant.now().plus(initialDelay);
        scheduled = scheduler.scheduleWithFixedDelay(
                this::runSafely,
                initialDelay.toMillis(),
                interval.toMillis(),
                TimeUnit.MILLISECONDS);
        log.info("snapshot auto backup enabled: interval={}, initialDelay={}, nextRunAt={}",
                interval, initialDelay, nextRunAt);
    }

    /**
     * 调度线程入口：任何异常都必须在这里被吃掉。
     *
     * <p>{@code scheduleWithFixedDelay} 的任务抛出异常后会取消后续执行；自动备份不能
     * 因为一次失败就永久停摆。
     */
    private void runSafely() {
        try {
            runOnce();
        } catch (Throwable error) {
            lastRun.set(RunRecord.failure(Instant.now(), Instant.now(),
                    "unexpected error: " + error.getClass().getSimpleName()));
            nextRunAt = Instant.now().plus(properties.interval());
            log.error("snapshot auto backup task failed unexpectedly", error);
        }
    }

    @Override
    public void stop() {
        if (!running.getAndSet(false)) {
            return;
        }
        ScheduledFuture<?> future = scheduled;
        scheduled = null;
        if (future != null) {
            future.cancel(false);
        }

        ScheduledExecutorService current = executor;
        executor = null;
        if (current == null) {
            return;
        }
        current.shutdownNow();
        try {
            if (!current.awaitTermination(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                log.warn("snapshot auto backup executor did not terminate within {}s",
                        STOP_TIMEOUT_SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("snapshot auto backup stopped");
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        // 启动顺序：恢复(10) → committer(50) → consumer(100) → 自动备份(200)，
        // 关闭时反过来，自动备份先停，不会再对停止中的引擎发起新快照。
        return 200;
    }

    /** 一次执行的不可变记录；{@code none()} 表示从未执行过。 */
    private record RunRecord(
            Instant startedAt,
            Instant finishedAt,
            String outcome,
            Long backupId,
            Long durationMillis,
            String error) {

        private static RunRecord none() {
            return new RunRecord(null, null, null, null, null, null);
        }

        private static RunRecord success(Instant startedAt, Instant finishedAt,
                                         long backupId, long durationMillis) {
            return new RunRecord(startedAt, finishedAt, OUTCOME_SUCCESS,
                    backupId, durationMillis, null);
        }

        private static RunRecord failure(Instant startedAt, Instant finishedAt, String error) {
            return new RunRecord(startedAt, finishedAt, OUTCOME_FAILED,
                    null, null, error);
        }

        private static RunRecord skipped(Instant startedAt, Instant finishedAt, String reason) {
            return new RunRecord(startedAt, finishedAt, OUTCOME_SKIPPED,
                    null, null, reason);
        }
    }
}
