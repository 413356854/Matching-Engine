package com.exchange.wal.aeron;

import com.exchange.common.metrics.FlowTiming;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import java.time.Instant;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@code wal-order-consumer} 的常开、低开销埋点：分发速率计数器与分阶段耗时。
 *
 * <p>只有 {@code wal-order-consumer} 线程写本地累计器（每条消息/每个批次只做
 * {@link System#nanoTime()} 与本地 long 累加），每轮 poll/flush 结束后由
 * {@link #flush()} 一次性刷入共享的 {@link FlowTiming} / {@link AtomicLong}，
 * 因此热路径没有共享原子写；HTTP 侧通过 {@link #json(long, long, long, long, int, int)}
 * 读取累计快照。统计从服务启动开始单调累计，排空后读取得到闭合值。</p>
 *
 * <p>阶段划分：</p>
 * <ul>
 *   <li>逐消息 ingress（按 lane=insert/update 拆分）：{@code ingress.total/copy/header/route}。
 *       {@code copy} 为 Aeron buffer 拷贝到 byte[]，{@code header} 为固定 29 字节轻量路由头读取
 *       （{@code OrderIngressCodec.type}/{@code symbolId}，不做全量 decode），{@code route} 为
 *       水位维护、Slot 路由、lane 判定与加入待投送列表；不含 pending 满 1000 时触发的 flush
 *       （该时间计入 flush.*）。</li>
 *   <li>逐批次 flush（按 lane 拆分）：{@code flush.total/assign/ring_publish/ring_publish.attempt/
 *       ring_publish.wait/encode/offer/offer.attempt/offer.wait}；开启
 *       {@code -Dexchange.offer.breakdown=true} 时 offer 内部再拆为
 *       {@code offer.setup/offer.copy/offer.frame/offer.tail}（逐 fragment 的 copyMemory 拷贝与
 *       帧头/循环开销，见 {@link OfferBreakdownProbe}）。
 *       {@code assign} 为序列号分配；{@code ring_publish} 含 Ring 满等待
 *       （{@code ring_publish.wait} 为其等待部分）；{@code encode} 为
 *       {@code OrderSlotBatchCodec.encode}；{@code offer} 含下游队列背压重试 park
 *       （{@code offer.wait} 为其等待部分）。子阶段与父阶段存在包含关系，不能相加。</li>
 *   <li>线程轮询/循环：{@code loop.poll.freeze-ack}、{@code loop.poll.submit}（每次
 *       {@code Subscription.poll} 调用）、{@code loop.flush-due}（未满批尾单检查与投送）、
 *       {@code loop.idle}（空闲策略等待）。poll 调用包含回调内消息处理及满批触发的 flush。</li>
 * </ul>
 *
 * <p>{@code flush.wait} / {@code offer.wait} 时间含线程调度延迟，是墙钟时间而非纯 CPU 时间。</p>
 */
final class OrderWalConsumerStats {

    private static final int INSERT_LANE = 0;
    private static final int UPDATE_LANE = 1;
    private static final String[] LANE_NAMES = {"insert", "update"};

    private static final int I_TOTAL = 0;
    private static final int I_COPY = 1;
    private static final int I_HEADER = 2;
    private static final int I_ROUTE = 3;
    private static final int F_TOTAL = 4;
    private static final int F_ASSIGN = 5;
    private static final int F_RING_PUBLISH = 6;
    private static final int F_RING_PUBLISH_ATTEMPT = 7;
    private static final int F_RING_PUBLISH_WAIT = 8;
    private static final int F_ENCODE = 9;
    private static final int F_OFFER = 10;
    private static final int F_OFFER_ATTEMPT = 11;
    private static final int F_OFFER_WAIT = 12;
    private static final int F_OFFER_SETUP = 13;
    private static final int F_OFFER_COPY = 14;
    private static final int F_OFFER_FRAME = 15;
    private static final int F_OFFER_TAIL = 16;
    private static final int STAGES_PER_LANE = 17;
    private static final String[] LANE_STAGE_NAMES = {
            "ingress.total",
            "ingress.copy",
            "ingress.header",
            "ingress.route",
            "flush.total",
            "flush.assign",
            "flush.ring_publish",
            "flush.ring_publish.attempt",
            "flush.ring_publish.wait",
            "flush.encode",
            "flush.offer",
            "flush.offer.attempt",
            "flush.offer.wait",
            "flush.offer.setup",
            "flush.offer.copy",
            "flush.offer.frame",
            "flush.offer.tail"
    };

    private static final int LOOP_POLL_FREEZE_ACK = 2 * STAGES_PER_LANE;
    private static final int LOOP_POLL_SUBMIT = LOOP_POLL_FREEZE_ACK + 1;
    private static final int LOOP_FLUSH_DUE = LOOP_POLL_FREEZE_ACK + 2;
    private static final int LOOP_IDLE = LOOP_POLL_FREEZE_ACK + 3;
    private static final int LOOP_BUSY = LOOP_POLL_FREEZE_ACK + 4;
    private static final String[] LOOP_STAGE_NAMES = {
            "order-wal.loop.poll.freeze-ack",
            "order-wal.loop.poll.submit",
            "order-wal.loop.flush-due",
            "order-wal.loop.idle",
            "order-wal.loop.busy"
    };
    private static final int FLOW_COUNT = 2 * STAGES_PER_LANE + LOOP_STAGE_NAMES.length;
    private static final String[] FLOW_NAMES = buildFlowNames();

    private static final int C_POLL_CALLS_FREEZE_ACK = 0;
    private static final int C_POLL_FRAGMENTS_FREEZE_ACK = 1;
    private static final int C_POLL_CALLS_SUBMIT = 2;
    private static final int C_POLL_FRAGMENTS_SUBMIT = 3;
    private static final int C_SUBMIT_POLL_SKIPPED_ROUNDS = 4;
    private static final int C_LOOP_ITERATIONS = 5;
    private static final int C_ZERO_FRAGMENT_ROUNDS = 6;
    private static final int C_RECORDS_NEW_ORDER = 7;
    private static final int C_RECORDS_FREEZE_ACK = 8;
    private static final int C_RECORDS_CANCEL = 9;
    private static final int C_BATCHES_INSERT = 10;
    private static final int C_RECORDS_INSERT = 11;
    private static final int C_ENVELOPE_BYTES_INSERT = 12;
    private static final int C_BATCHES_UPDATE = 13;
    private static final int C_RECORDS_UPDATE = 14;
    private static final int C_ENVELOPE_BYTES_UPDATE = 15;
    private static final int C_RING_WAIT_COUNT_INSERT = 16;
    private static final int C_RING_WAIT_COUNT_UPDATE = 17;
    private static final int C_OFFER_WAIT_COUNT_INSERT = 18;
    private static final int C_OFFER_WAIT_COUNT_UPDATE = 19;
    private static final int C_OFFER_FRAGMENTS_INSERT = 20;
    private static final int C_OFFER_FRAGMENTS_UPDATE = 21;
    private static final int C_FREEZE_ACK_POLL_SKIPPED_ROUNDS = 22;
    private static final int C_SUBMIT_SETTLE_POLL_SKIPPED_ROUNDS = 23;
    private static final int C_FREEZE_ACK_BATCH_RECORDS = 24;
    private static final int C_FREEZE_ACK_BATCH_RESTORED_RECORDS = 25;
    private static final int COUNTER_COUNT = 26;
    private static final String[] COUNTER_NAMES = {
            "pollCallsFreezeAck",
            "pollFragmentsFreezeAck",
            "pollCallsSubmit",
            "pollFragmentsSubmit",
            "submitPollSkippedRounds",
            "loopIterations",
            "zeroFragmentRounds",
            "recordsNewOrder",
            "recordsFreezeAck",
            "recordsCancel",
            "batchesInsert",
            "recordsInsert",
            "envelopeBytesInsert",
            "batchesUpdate",
            "recordsUpdate",
            "envelopeBytesUpdate",
            "ringWaitCountInsert",
            "ringWaitCountUpdate",
            "offerWaitCountInsert",
            "offerWaitCountUpdate",
            "offerFragmentsInsert",
            "offerFragmentsUpdate",
            "freezeAckPollSkippedRounds",
            "submitSettlePollSkippedRounds",
            "freezeAckBatchRecords",
            "freezeAckBatchRestoredRecords"
    };

    private final long startNanos = System.nanoTime();
    private final FlowTiming[] timings = new FlowTiming[FLOW_COUNT];
    private final FlowTiming.Batch[] batches = new FlowTiming.Batch[FLOW_COUNT];
    private final long[] localCounters = new long[COUNTER_COUNT];
    private final AtomicLong[] counters = new AtomicLong[COUNTER_COUNT];

    OrderWalConsumerStats() {
        for (int i = 0; i < FLOW_COUNT; i++) {
            timings[i] = new FlowTiming();
            batches[i] = new FlowTiming.Batch();
        }
        for (int i = 0; i < COUNTER_COUNT; i++) {
            counters[i] = new AtomicLong();
        }
    }

    private static String[] buildFlowNames() {
        String[] names = new String[FLOW_COUNT];
        int index = 0;
        for (int lane = 0; lane < LANE_NAMES.length; lane++) {
            for (String stage : LANE_STAGE_NAMES) {
                names[index++] = "order-wal." + LANE_NAMES[lane] + "." + stage;
            }
        }
        for (String loopName : LOOP_STAGE_NAMES) {
            names[index++] = loopName;
        }
        return names;
    }

    private static int laneIndex(OrderSlotBatchCodec.Lane lane) {
        return lane == OrderSlotBatchCodec.Lane.INSERT ? INSERT_LANE : UPDATE_LANE;
    }

    private static void add(FlowTiming.Batch batch, long nanos) {
        batch.add(Math.max(0L, nanos));
    }

    private void recordLane(
            OrderSlotBatchCodec.Lane lane, int stageWithinLane, long nanos) {
        add(batches[laneIndex(lane) * STAGES_PER_LANE + stageWithinLane], nanos);
    }

    void recordPollFreezeAck(long nanos, int fragments) {
        add(batches[LOOP_POLL_FREEZE_ACK], nanos);
        localCounters[C_POLL_CALLS_FREEZE_ACK]++;
        localCounters[C_POLL_FRAGMENTS_FREEZE_ACK] += fragments;
    }

    void recordPollSubmit(long nanos, int fragments) {
        add(batches[LOOP_POLL_SUBMIT], nanos);
        localCounters[C_POLL_CALLS_SUBMIT]++;
        localCounters[C_POLL_FRAGMENTS_SUBMIT] += fragments;
    }

    /** submit 入口因 freeze 水位占位失败（或 settle 占位失败时已回滚）跳过本轮 poll。 */
    void recordSubmitPollSkipped() {
        localCounters[C_SUBMIT_POLL_SKIPPED_ROUNDS]++;
    }

    /** freeze-ack 入口因 settle 水位占位失败跳过本轮 poll。 */
    void recordFreezeAckPollSkipped() {
        localCounters[C_FREEZE_ACK_POLL_SKIPPED_ROUNDS]++;
    }

    /** submit 入口因 settle 水位占位失败跳过本轮 poll。 */
    void recordSubmitSettlePollSkipped() {
        localCounters[C_SUBMIT_SETTLE_POLL_SKIPPED_ROUNDS]++;
    }

    /** 消费到一条 order-freeze-ack-wal 上的 freeze-ack 批次记录：按消费消息数回补 freeze-ack 水位。 */
    void recordFreezeAckBatchRecord(int consumedRecords) {
        localCounters[C_FREEZE_ACK_BATCH_RECORDS]++;
        localCounters[C_FREEZE_ACK_BATCH_RESTORED_RECORDS] += consumedRecords;
    }

    void recordLoopIteration(int fragments) {
        localCounters[C_LOOP_ITERATIONS]++;
        if (fragments == 0) {
            localCounters[C_ZERO_FRAGMENT_ROUNDS]++;
        }
    }

    void recordFlushDue(long nanos) {
        add(batches[LOOP_FLUSH_DUE], nanos);
    }

    void recordIdle(long nanos) {
        add(batches[LOOP_IDLE], nanos);
    }

    /** 一整轮非 idle 处理（poll + 各入口回调 + flushDue）的墙钟耗时。 */
    void recordBusy(long nanos) {
        add(batches[LOOP_BUSY], nanos);
    }

    void recordNewOrder() {
        localCounters[C_RECORDS_NEW_ORDER]++;
    }

    void recordFreezeAck() {
        localCounters[C_RECORDS_FREEZE_ACK]++;
    }

    void recordCancel() {
        localCounters[C_RECORDS_CANCEL]++;
    }

    void recordIngress(
            OrderSlotBatchCodec.Lane lane,
            long totalNanos,
            long copyNanos,
            long headerNanos,
            long routeNanos) {
        recordLane(lane, I_TOTAL, totalNanos);
        recordLane(lane, I_COPY, copyNanos);
        recordLane(lane, I_HEADER, headerNanos);
        recordLane(lane, I_ROUTE, routeNanos);
    }

    void recordFlushTotal(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_TOTAL, nanos);
    }

    void recordFlushAssign(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_ASSIGN, nanos);
    }

    void recordFlushBatch(OrderSlotBatchCodec.Lane lane, int records) {
        if (lane == OrderSlotBatchCodec.Lane.INSERT) {
            localCounters[C_BATCHES_INSERT]++;
            localCounters[C_RECORDS_INSERT] += records;
        } else {
            localCounters[C_BATCHES_UPDATE]++;
            localCounters[C_RECORDS_UPDATE] += records;
        }
    }

    void recordEnvelopeBytes(OrderSlotBatchCodec.Lane lane, int bytes) {
        if (lane == OrderSlotBatchCodec.Lane.INSERT) {
            localCounters[C_ENVELOPE_BYTES_INSERT] += bytes;
        } else {
            localCounters[C_ENVELOPE_BYTES_UPDATE] += bytes;
        }
    }

    void recordRingPublishTotal(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_RING_PUBLISH, nanos);
    }

    void recordRingPublishAttempt(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_RING_PUBLISH_ATTEMPT, nanos);
    }

    void recordRingPublishWait(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_RING_PUBLISH_WAIT, nanos);
        if (lane == OrderSlotBatchCodec.Lane.INSERT) {
            localCounters[C_RING_WAIT_COUNT_INSERT]++;
        } else {
            localCounters[C_RING_WAIT_COUNT_UPDATE]++;
        }
    }

    void recordEncode(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_ENCODE, nanos);
    }

    void recordOfferTotal(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_OFFER, nanos);
    }

    void recordOfferAttempt(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_OFFER_ATTEMPT, nanos);
    }

    void recordOfferWait(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_OFFER_WAIT, nanos);
        if (lane == OrderSlotBatchCodec.Lane.INSERT) {
            localCounters[C_OFFER_WAIT_COUNT_INSERT]++;
        } else {
            localCounters[C_OFFER_WAIT_COUNT_UPDATE]++;
        }
    }

    /** 开启 -Dexchange.offer.breakdown=true 时的逐 fragment 递归拆分阶段。 */
    void recordOfferSetup(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_OFFER_SETUP, nanos);
    }

    void recordOfferCopy(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_OFFER_COPY, nanos);
    }

    void recordOfferFrame(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_OFFER_FRAME, nanos);
    }

    void recordOfferTail(OrderSlotBatchCodec.Lane lane, long nanos) {
        recordLane(lane, F_OFFER_TAIL, nanos);
    }

    void recordOfferFragments(OrderSlotBatchCodec.Lane lane, int fragments) {
        if (lane == OrderSlotBatchCodec.Lane.INSERT) {
            localCounters[C_OFFER_FRAGMENTS_INSERT] += fragments;
        } else {
            localCounters[C_OFFER_FRAGMENTS_UPDATE] += fragments;
        }
    }

    /**
     * 把消费者线程本地的批次耗时与计数器刷入共享累计值。只能由
     * {@code wal-order-consumer} 线程调用。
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
        long decodedRecords = snapshot[C_RECORDS_NEW_ORDER]
                + snapshot[C_RECORDS_FREEZE_ACK]
                + snapshot[C_RECORDS_CANCEL];

        StringBuilder json = new StringBuilder(4_096);
        json.append("{\"timestamp\":\"").append(Instant.now()).append("\"")
                .append(",\"service\":\"wal\"")
                .append(",\"consumer\":\"wal-order-consumer\"")
                .append(",\"scope\":\"always-on wal-order-consumer timing: per-message ingress "
                        + "(copy/header/route) and per-batch flush (assign/ring_publish/encode/offer "
                        + "with inclusive wait sub-stages), plus loop poll/flush-due/idle wall time; "
                        + "cumulative since service start; nested stages overlap\"")
                .append(",\"unit\":\"milliseconds\"")
                .append(",\"elapsedMs\":").append(millis(elapsedNanos))
                .append(",\"rates\":{")
                .append("\"decodedRecordsPerSec\":").append(rate(decodedRecords, elapsedSeconds))
                .append(",\"consumedRecordsPerSec\":").append(rate(consumedRecords, elapsedSeconds))
                .append(",\"distributedRecordsPerSec\":")
                .append(rate(distributedRecords, elapsedSeconds))
                .append('}')
                .append(",\"coarse\":[");
        FlowTiming.Snapshot busy = timings[LOOP_BUSY].snapshot();
        FlowTiming.Snapshot idle = timings[LOOP_IDLE].snapshot();
        long maxIngressNanos = Math.max(
                timings[INSERT_LANE * STAGES_PER_LANE + I_TOTAL].snapshot().maxNanos(),
                timings[UPDATE_LANE * STAGES_PER_LANE + I_TOTAL].snapshot().maxNanos());
        appendCoarseFlow(
                json, decodedRecords, busy.totalNanos(), idle.totalNanos(), elapsedNanos,
                maxIngressNanos);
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
            FlowTiming.Snapshot snapshotFlow = timings[i].snapshot();
            if (!first) {
                json.append(',');
            }
            first = false;
            json.append("{\"flow\":\"").append(FLOW_NAMES[i]).append('"')
                    .append(",\"count\":").append(snapshotFlow.count())
                    .append(",\"totalMs\":").append(millis(snapshotFlow.totalNanos()))
                    .append(",\"avgUs\":").append(micros(snapshotFlow.totalNanos(),
                            snapshotFlow.count()))
                    .append(",\"maxMs\":").append(millis(snapshotFlow.maxNanos()))
                    .append('}');
        }
        json.append("]}");
        return json.toString();
    }

    private static void appendCoarseFlow(
            StringBuilder json,
            long count,
            long busyNanos,
            long idleNanos,
            long elapsedNanos,
            long maxIngressNanos) {
        double elapsedSeconds = elapsedNanos / 1_000_000_000.0;
        double busySeconds = busyNanos / 1_000_000_000.0;
        double avgUs = count == 0L ? 0.0 : busyNanos / 1_000.0 / count;
        double eventsPerSec = elapsedSeconds <= 0.0 ? 0.0 : count / elapsedSeconds;
        double capacity = busySeconds <= 0.0 ? 0.0 : count / busySeconds;
        double busyPct = elapsedNanos <= 0L ? 0.0 : (double) busyNanos / elapsedNanos;
        json.append("{\"flow\":\"wal.order\"")
                .append(",\"threads\":1")
                .append(",\"count\":").append(count)
                .append(",\"totalMs\":").append(millis(busyNanos))
                .append(",\"avgUs\":").append(String.format(Locale.ROOT, "%.3f", avgUs))
                .append(",\"maxMs\":").append(millis(maxIngressNanos))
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
