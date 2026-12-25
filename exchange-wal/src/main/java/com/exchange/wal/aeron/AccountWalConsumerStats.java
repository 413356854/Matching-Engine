package com.exchange.wal.aeron;

import com.exchange.common.metrics.FlowTiming;
import com.exchange.common.rpc.AccountCommandCodec;
import java.time.Instant;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@code wal-account-consumer} 的常开耗时埋点。
 *
 * <p>粗粒度阶段：</p>
 * <ul>
 *   <li>逐记录 {@code account-wal.ingress}：命令 decode、按 userId 路由、加入 pending 列表
 *       （不含满批触发的 flush）；</li>
 *   <li>逐批 {@code account-wal.flush.total}：取号、发布 Slot Ring、编码
 *       {@link com.exchange.common.rpc.SlotWalEnvelope} 并 offer 到 Account Slot 队列；</li>
 *   <li>线程循环：{@code loop.busy}（整轮非 idle 处理）、{@code loop.poll.settle} /
 *       {@code loop.poll.freeze}（各入口 {@code Subscription.poll} 调用，包含回调内的 ingress
 *       与满批 flush）、{@code loop.flush-due}、{@code loop.idle}。</li>
 * </ul>
 *
 * <p>递归子阶段（2026-12-19 新增，用于定位主耗时代码段）：</p>
 * <ul>
 *   <li>逐入站消息：{@code message.copy}（Aeron buffer 拷贝到 byte[]）、
 *       {@code message.dispatch}（{@code handleAccountPayload} 总时间）、
 *       {@code batch.decode}（{@code AccountCommandBatchCodec.decode}，含逐条命令 byte[] 拷贝）、
 *       {@code batch.watermark}（批末双水位原子更新）；</li>
 *   <li>逐记录 ingress 子阶段（<b>抽样</b>，默认每 64 条记录取 1 条，可用
 *       {@code -Dwal.account.ingress.sample-every=N} 调整，1 为全量）：
 *       {@code ingress.header}（{@code AccountCommandCodec.type}/{@code userId} 轻量路由头读取，
 *       不做全量 {@code decode}）、
 *       {@code ingress.route}（Freeze 判定 + Slot 路由 + 命令计数）、
 *       {@code ingress.pending_add}（加入 pending 列表）；</li>
 *   <li>逐批 flush 子阶段（全量）：{@code flush.assign}（序列号分配）、
 *       {@code flush.ring_publish} 及其 {@code .attempt} / {@code .wait}、
 *       {@code flush.envelope_encode}（{@code SlotWalEnvelope.encodeBatch}）、
 *       {@code flush.offer} 及其 {@code .prepare} / {@code .attempt} / {@code .wait}。</li>
 * </ul>
 *
 * <p>与 {@link OrderWalConsumerStats} 一样，只有 {@code wal-account-consumer} 线程写本地
 * {@link FlowTiming.Batch} 和本地 long 计数，每轮循环末 {@link #flush()} 一次性刷入共享累计值，
 * 热路径不产生共享原子写。所有耗时均为墙钟时间，包含线程调度、GC 与下游背压等待。
 * 递归子阶段与父阶段存在包含关系，不能相加。</p>
 */
final class AccountWalConsumerStats {

    private static final int F_INGRESS = 0;
    private static final int F_FLUSH_TOTAL = 1;
    private static final int F_LOOP_BUSY = 2;
    private static final int F_POLL_SETTLE = 3;
    private static final int F_POLL_FREEZE = 4;
    private static final int F_FLUSH_DUE = 5;
    private static final int F_IDLE = 6;
    private static final int F_INGRESS_HEADER = 7;
    private static final int F_INGRESS_ROUTE = 8;
    private static final int F_INGRESS_PENDING_ADD = 9;
    private static final int F_MESSAGE_COPY = 10;
    private static final int F_MESSAGE_DISPATCH = 11;
    private static final int F_BATCH_DECODE = 12;
    private static final int F_BATCH_WATERMARK = 13;
    private static final int F_FLUSH_ASSIGN = 14;
    private static final int F_RING_PUBLISH = 15;
    private static final int F_RING_PUBLISH_ATTEMPT = 16;
    private static final int F_RING_PUBLISH_WAIT = 17;
    private static final int F_ENVELOPE_ENCODE = 18;
    private static final int F_OFFER = 19;
    private static final int F_OFFER_PREPARE = 20;
    private static final int F_OFFER_ATTEMPT = 21;
    private static final int F_OFFER_WAIT = 22;
    private static final int FLOW_COUNT = 23;
    private static final String[] FLOW_NAMES = {
            "account-wal.ingress",
            "account-wal.flush.total",
            "account-wal.loop.busy",
            "account-wal.loop.poll.settle",
            "account-wal.loop.poll.freeze",
            "account-wal.loop.flush-due",
            "account-wal.loop.idle",
            "account-wal.ingress.header",
            "account-wal.ingress.route",
            "account-wal.ingress.pending_add",
            "account-wal.message.copy",
            "account-wal.message.dispatch",
            "account-wal.batch.decode",
            "account-wal.batch.watermark",
            "account-wal.flush.assign",
            "account-wal.flush.ring_publish",
            "account-wal.flush.ring_publish.attempt",
            "account-wal.flush.ring_publish.wait",
            "account-wal.flush.envelope_encode",
            "account-wal.flush.offer",
            "account-wal.flush.offer.prepare",
            "account-wal.flush.offer.attempt",
            "account-wal.flush.offer.wait"
    };

    private static final int C_POLL_CALLS_SETTLE = 0;
    private static final int C_POLL_FRAGMENTS_SETTLE = 1;
    private static final int C_POLL_CALLS_FREEZE = 2;
    private static final int C_POLL_FRAGMENTS_FREEZE = 3;
    private static final int C_FREEZE_POLL_SKIPPED_ROUNDS = 4;
    private static final int C_LOOP_ITERATIONS = 5;
    private static final int C_ZERO_FRAGMENT_ROUNDS = 6;
    private static final int C_RECORDS_FREEZE = 7;
    private static final int C_RECORDS_RELEASE = 8;
    private static final int C_RECORDS_SETTLE = 9;
    private static final int C_RECORDS_DEPOSIT = 10;
    private static final int C_BATCHES = 11;
    private static final int C_RECORDS = 12;
    private static final int C_SETTLE_BATCH_RECORDS = 13;
    private static final int C_SETTLE_BATCH_RESTORED_RECORDS = 14;
    private static final int C_FREEZE_BATCH_RECORDS = 15;
    private static final int C_FREEZE_BATCH_RESTORED_RECORDS = 16;
    private static final int C_SETTLE_POLL_SKIPPED_ROUNDS = 17;
    private static final int COUNTER_COUNT = 18;
    private static final String[] COUNTER_NAMES = {
            "pollCallsSettle",
            "pollFragmentsSettle",
            "pollCallsFreeze",
            "pollFragmentsFreeze",
            "freezePollSkippedRounds",
            "loopIterations",
            "zeroFragmentRounds",
            "recordsFreeze",
            "recordsRelease",
            "recordsSettle",
            "recordsDeposit",
            "batches",
            "records",
            "settleBatchRecords",
            "settleBatchRestoredRecords",
            "freezeBatchRecords",
            "freezeBatchRestoredRecords",
            "settlePollSkippedRounds"
    };

    private static final String INGRESS_SAMPLE_EVERY_PROPERTY =
            "wal.account.ingress.sample-every";
    private static final int DEFAULT_INGRESS_SAMPLE_EVERY = 64;

    private final long startNanos = System.nanoTime();
    private final int ingressSampleEvery;
    private int ingressSampleCounter;
    private final FlowTiming[] timings = new FlowTiming[FLOW_COUNT];
    private final FlowTiming.Batch[] batches = new FlowTiming.Batch[FLOW_COUNT];
    private final long[] localCounters = new long[COUNTER_COUNT];
    private final AtomicLong[] counters = new AtomicLong[COUNTER_COUNT];

    AccountWalConsumerStats() {
        this.ingressSampleEvery = readIngressSampleEvery();
        for (int i = 0; i < FLOW_COUNT; i++) {
            timings[i] = new FlowTiming();
            batches[i] = new FlowTiming.Batch();
        }
        for (int i = 0; i < COUNTER_COUNT; i++) {
            counters[i] = new AtomicLong();
        }
    }

    private static int readIngressSampleEvery() {
        String raw = System.getProperty(INGRESS_SAMPLE_EVERY_PROPERTY);
        if (raw != null) {
            try {
                int value = Integer.parseInt(raw.trim());
                if (value >= 1) {
                    return value;
                }
            } catch (NumberFormatException ignored) {
                // 非法值回退默认抽样
            }
        }
        return DEFAULT_INGRESS_SAMPLE_EVERY;
    }

    /** 当前线程是否对下一条记录的 ingress 子阶段采样。仅 consumer 线程调用。 */
    boolean sampleIngress() {
        if (ingressSampleEvery <= 1) {
            return true;
        }
        if (++ingressSampleCounter >= ingressSampleEvery) {
            ingressSampleCounter = 0;
            return true;
        }
        return false;
    }

    private static void add(FlowTiming.Batch batch, long nanos) {
        batch.add(Math.max(0L, nanos));
    }

    void recordCommand(byte type) {
        switch (type) {
            case AccountCommandCodec.TYPE_FREEZE -> localCounters[C_RECORDS_FREEZE]++;
            case AccountCommandCodec.TYPE_RELEASE -> localCounters[C_RECORDS_RELEASE]++;
            case AccountCommandCodec.TYPE_SETTLE_FILL -> localCounters[C_RECORDS_SETTLE]++;
            case AccountCommandCodec.TYPE_DEPOSIT -> localCounters[C_RECORDS_DEPOSIT]++;
            default -> throw new IllegalArgumentException("unknown account command type: " + type);
        }
    }

    void recordIngress(long nanos) {
        add(batches[F_INGRESS], nanos);
    }

    void recordIngressBreakdown(long headerNanos, long routeNanos, long pendingAddNanos) {
        add(batches[F_INGRESS_HEADER], headerNanos);
        add(batches[F_INGRESS_ROUTE], routeNanos);
        add(batches[F_INGRESS_PENDING_ADD], pendingAddNanos);
    }

    void recordMessageCopy(long nanos) {
        add(batches[F_MESSAGE_COPY], nanos);
    }

    void recordMessageDispatch(long nanos) {
        add(batches[F_MESSAGE_DISPATCH], nanos);
    }

    void recordBatchDecode(long nanos) {
        add(batches[F_BATCH_DECODE], nanos);
    }

    void recordBatchWatermark(long nanos) {
        add(batches[F_BATCH_WATERMARK], nanos);
    }

    void recordFlushTotal(long nanos) {
        add(batches[F_FLUSH_TOTAL], nanos);
    }

    void recordFlushAssign(long nanos) {
        add(batches[F_FLUSH_ASSIGN], nanos);
    }

    void recordRingPublishTotal(long nanos) {
        add(batches[F_RING_PUBLISH], nanos);
    }

    void recordRingPublishAttempt(long nanos) {
        add(batches[F_RING_PUBLISH_ATTEMPT], nanos);
    }

    void recordRingPublishWait(long nanos) {
        add(batches[F_RING_PUBLISH_WAIT], nanos);
    }

    void recordEnvelopeEncode(long nanos) {
        add(batches[F_ENVELOPE_ENCODE], nanos);
    }

    void recordOfferTotal(long nanos) {
        add(batches[F_OFFER], nanos);
    }

    void recordOfferPrepare(long nanos) {
        add(batches[F_OFFER_PREPARE], nanos);
    }

    void recordOfferAttempt(long nanos) {
        add(batches[F_OFFER_ATTEMPT], nanos);
    }

    void recordOfferWait(long nanos) {
        add(batches[F_OFFER_WAIT], nanos);
    }

    void recordFlushBatch(int records) {
        localCounters[C_BATCHES]++;
        localCounters[C_RECORDS] += records;
    }

    /** 消费到一条 account-settle-wal 上的 settle 批次记录：按消费消息数回补 settle 水位。 */
    void recordSettleBatchRecord(int consumedRecords) {
        localCounters[C_SETTLE_BATCH_RECORDS]++;
        localCounters[C_SETTLE_BATCH_RESTORED_RECORDS] += consumedRecords;
    }

    /** 消费到一条 account-freeze-wal 上的 freeze 批次记录：按消费消息数回补 freeze 水位。 */
    void recordFreezeBatchRecord(int consumedRecords) {
        localCounters[C_FREEZE_BATCH_RECORDS]++;
        localCounters[C_FREEZE_BATCH_RESTORED_RECORDS] += consumedRecords;
    }

    void recordBusy(long nanos) {
        add(batches[F_LOOP_BUSY], nanos);
    }

    void recordPollSettle(long nanos, int fragments) {
        add(batches[F_POLL_SETTLE], nanos);
        localCounters[C_POLL_CALLS_SETTLE]++;
        localCounters[C_POLL_FRAGMENTS_SETTLE] += fragments;
    }

    void recordPollFreeze(long nanos, int fragments) {
        add(batches[F_POLL_FREEZE], nanos);
        localCounters[C_POLL_CALLS_FREEZE]++;
        localCounters[C_POLL_FRAGMENTS_FREEZE] += fragments;
    }

    void recordFreezePollSkipped() {
        localCounters[C_FREEZE_POLL_SKIPPED_ROUNDS]++;
    }

    /** 保留统计字段兼容旧监控：account-settle-wal 已不再受水位门控，该计数恒为 0。 */
    void recordSettlePollSkipped() {
        localCounters[C_SETTLE_POLL_SKIPPED_ROUNDS]++;
    }

    void recordFlushDue(long nanos) {
        add(batches[F_FLUSH_DUE], nanos);
    }

    void recordLoopIteration(int fragments) {
        localCounters[C_LOOP_ITERATIONS]++;
        if (fragments == 0) {
            localCounters[C_ZERO_FRAGMENT_ROUNDS]++;
        }
    }

    void recordIdle(long nanos) {
        add(batches[F_IDLE], nanos);
    }

    /**
     * 把消费者线程本地的批次耗时与计数器刷入共享累计值。只能由
     * {@code wal-account-consumer} 线程调用。
     */
    void flush() {
        for (int i = 0; i < FLOW_COUNT; i++) {
            FlowTiming.Batch batch = batches[i];
            if (!batch.isEmpty()) {
                batch.flushTo(timings[i]);
            }
        }
        for (int i = 0; i < COUNTER_COUNT; i++) {
            long value = localCounters[i];
            if (value != 0L) {
                counters[i].addAndGet(value);
                localCounters[i] = 0L;
            }
        }
    }

    String json(
            long consumedRecords,
            long distributedRecords,
            long persistedRecords,
            long errors,
            int freezeWatermark,
            int freezeAckWatermark,
            int settleWatermark) {
        long elapsedNanos = Math.max(1L, System.nanoTime() - startNanos);
        double elapsedSeconds = elapsedNanos / 1_000_000_000.0;
        long[] snapshot = new long[COUNTER_COUNT];
        for (int i = 0; i < COUNTER_COUNT; i++) {
            snapshot[i] = counters[i].get();
        }
        long decodedRecords = snapshot[C_RECORDS_FREEZE]
                + snapshot[C_RECORDS_RELEASE]
                + snapshot[C_RECORDS_SETTLE]
                + snapshot[C_RECORDS_DEPOSIT];

        StringBuilder json = new StringBuilder(4_096);
        json.append("{\"timestamp\":\"").append(Instant.now()).append("\"")
                .append(",\"service\":\"wal\"")
                .append(",\"consumer\":\"wal-account-consumer\"")
                .append(",\"scope\":\"always-on wal-account-consumer timing: per-record "
                        + "ingress (sampled header/route/pending_add sub-stages), per-message "
                        + "copy/dispatch/batch decode/watermark, per-batch flush "
                        + "(assign/ring_publish/envelope_encode/offer), and loop "
                        + "poll/flush-due/idle/busy wall time; cumulative since service start\"")
                .append(",\"unit\":\"milliseconds\"")
                .append(",\"elapsedMs\":").append(millis(elapsedNanos))
                .append(",\"ingressBreakdownSampleEvery\":").append(ingressSampleEvery)
                .append(",\"rates\":{")
                .append("\"decodedRecordsPerSec\":").append(rate(decodedRecords, elapsedSeconds))
                .append(",\"consumedRecordsPerSec\":").append(rate(consumedRecords, elapsedSeconds))
                .append(",\"distributedRecordsPerSec\":")
                .append(rate(distributedRecords, elapsedSeconds))
                .append('}')
                .append(",\"coarse\":[");
        FlowTiming.Snapshot busy = timings[F_LOOP_BUSY].snapshot();
        FlowTiming.Snapshot idle = timings[F_IDLE].snapshot();
        FlowTiming.Snapshot ingress = timings[F_INGRESS].snapshot();
        appendCoarseFlow(
                json, "wal.account", 1, decodedRecords, busy.totalNanos(), idle.totalNanos(),
                elapsedNanos, ingress.maxNanos());
        json.append("],\"counters\":{");
        for (int i = 0; i < COUNTER_COUNT; i++) {
            if (i > 0) {
                json.append(',');
            }
            json.append('"').append(COUNTER_NAMES[i]).append("\":").append(snapshot[i]);
        }
        json.append(",\"decodedRecords\":").append(decodedRecords)
                .append(",\"consumedRecords\":").append(consumedRecords)
                .append(",\"distributedRecords\":").append(distributedRecords)
                .append(",\"persistedRecords\":").append(persistedRecords)
                .append(",\"errors\":").append(errors)
                .append(",\"freezeWatermark\":").append(freezeWatermark)
                .append(",\"freezeAckWatermark\":").append(freezeAckWatermark)
                .append(",\"settleWatermark\":").append(settleWatermark)
                .append("},\"flows\":[");
        boolean first = true;
        for (int i = 0; i < FLOW_COUNT; i++) {
            FlowTiming.Snapshot flow = timings[i].snapshot();
            if (!first) {
                json.append(',');
            }
            first = false;
            json.append("{\"flow\":\"").append(FLOW_NAMES[i]).append('"')
                    .append(",\"count\":").append(flow.count())
                    .append(",\"totalMs\":").append(millis(flow.totalNanos()))
                    .append(",\"avgUs\":").append(micros(flow.totalNanos(), flow.count()))
                    .append(",\"maxMs\":").append(millis(flow.maxNanos()))
                    .append('}');
        }
        json.append("]}");
        return json.toString();
    }

    private static void appendCoarseFlow(
            StringBuilder json,
            String flow,
            int threads,
            long count,
            long busyNanos,
            long idleNanos,
            long elapsedNanos,
            long maxNanos) {
        double elapsedSeconds = elapsedNanos / 1_000_000_000.0;
        double busySeconds = busyNanos / 1_000_000_000.0;
        double avgUs = count == 0L ? 0.0 : busyNanos / 1_000.0 / count;
        double eventsPerSec = elapsedSeconds <= 0.0 ? 0.0 : count / elapsedSeconds;
        double capacity = busySeconds <= 0.0 ? 0.0 : count / busySeconds;
        double busyPct = threads <= 0 || elapsedNanos <= 0L
                ? 0.0
                : (double) busyNanos / (double) elapsedNanos / threads;
        json.append("{\"flow\":\"").append(flow).append('"')
                .append(",\"threads\":").append(threads)
                .append(",\"count\":").append(count)
                .append(",\"totalMs\":").append(millis(busyNanos))
                .append(",\"avgUs\":").append(String.format(Locale.ROOT, "%.3f", avgUs))
                .append(",\"maxMs\":").append(millis(maxNanos))
                .append(",\"eventsPerSec\":")
                .append(String.format(Locale.ROOT, "%.3f", eventsPerSec))
                .append(",\"capacityEventsPerSec\":")
                .append(String.format(Locale.ROOT, "%.3f", capacity))
                .append(",\"busyPct\":")
                .append(String.format(Locale.ROOT, "%.4f", busyPct))
                .append(",\"idleMs\":").append(millis(idleNanos))
                .append('}');
    }

    private static String millis(long nanos) {
        return String.format(Locale.ROOT, "%.6f", nanos / 1_000_000.0);
    }

    private static String micros(long nanos, long count) {
        return count == 0L
                ? "0.000"
                : String.format(Locale.ROOT, "%.3f", nanos / 1_000.0 / count);
    }

    private static String rate(long records, double elapsedSeconds) {
        return String.format(Locale.ROOT, "%.3f",
                elapsedSeconds <= 0.0 ? 0.0 : records / elapsedSeconds);
    }
}
