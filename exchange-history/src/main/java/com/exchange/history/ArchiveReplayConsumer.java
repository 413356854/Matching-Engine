package com.exchange.history;

import com.exchange.common.history.FundsFlowRecord;
import com.exchange.common.history.FundsFlowRecordPool;
import com.exchange.common.history.OrderHistoryRecord;
import com.exchange.common.history.OrderHistoryRecordPool;
import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.history.TradeHistoryRecordPool;
import com.exchange.common.rpc.FundsFlowBatchCodec;
import com.exchange.common.rpc.OrderHistoryBatchCodec;
import com.exchange.common.rpc.TradeHistoryBatchCodec;
import com.exchange.transport.aeron.AeronIdleStrategies;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Image;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.logbuffer.Header;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;

/**
 * 基于 Aeron Archive 回放的历史落库消费者。
 *
 * <p>与直接订阅实时 Stream 的 {@link OrderHistoryConsumer}/{@link TradeHistoryConsumer} 不同：
 * Order Slot 的 {@code order-slot-N-history-aeron}（1300+N）、
 * {@code order-slot-N-trade-aeron}（1400+N）以及 Account 的
 * {@code account-funds-flow-aeron}（1600）先由 history 进程内的
 * {@link HistoryArchive} 录制到磁盘；本消费者再从 Archive 按 checkpoint 回放，解码批次写入
 * QuestDB 的 {@code order_history} / {@code mf_trade} / {@code mf_funds_flow}，并在每批写成功后
 * 推进 {@code aeron_checkpoint} 表。QuestDB 慢或不可用时回放暂停（只阻塞回放 publication，
 * 不影响 Archive 录制与 Order/Account 侧消息生产），恢复后从 pending 批次继续，不丢数据；
 * 极端情况下 checkpoint 落后导致重复回放，由 QuestDB 历史表的 DEDUP 键保证幂等。</p>
 *
 * <p>每个源 Stream 独占一条回放 Stream（默认 5000+N / 5100+N / 5200），订阅在构造时建立，
 * 引擎线程单线程轮询全部回放 Stream，并负责发现/切换到 Archive 中的新 recording。</p>
 */
public final class ArchiveReplayConsumer implements AutoCloseable {

    private static final Logger LOG = System.getLogger(ArchiveReplayConsumer.class.getName());
    /** Archive recordingId 从 0 开始，因此用 -1 表示尚无 checkpoint。 */
    private static final long NO_RECORDING = -1L;
    /** 每次只 poll 一个 fragment：写 QuestDB 失败时不会在同一次 poll 中丢掉后续消息。 */
    private static final int POLL_FRAGMENTS = 1;
    private static final long DISCOVERY_INTERVAL_NANOS = 200_000_000L;
    private static final long REPLAY_IMAGE_CONNECT_TIMEOUT_NANOS = 10_000_000_000L;
    /** 共享源 Stream（资金流水）没有单 Slot 归属，批次内 slot 只用于观测。 */
    private static final int SHARED_STREAM_SLOT = -1;

    /** 历史流类型。 */
    public enum Kind {
        ORDER_HISTORY(AeronCheckpoint.KIND_ORDER_HISTORY),
        TRADE(AeronCheckpoint.KIND_TRADE),
        FUNDS_FLOW(AeronCheckpoint.KIND_FUNDS_FLOW);

        private final String wireName;

        Kind(String wireName) {
            this.wireName = wireName;
        }

        public String wireName() {
            return wireName;
        }
    }

    private final class StreamState {
        final Kind kind;
        final int slot;
        final int sourceStreamId;
        final int replayStreamId;
        final Subscription subscription;
        final FragmentAssembler assembler;
        final AtomicLong batches = new AtomicLong();
        final AtomicLong records = new AtomicLong();
        final AtomicLong decodeErrors = new AtomicLong();
        volatile long recordingId = NO_RECORDING;
        volatile long position;
        volatile boolean replayActive;
        boolean recordingRequested;
        long replaySessionId;
        int replayImageSessionId;
        long replayStopPosition = AeronArchive.NULL_POSITION;
        boolean replayImageSeen;
        long replayStartedNanos;
        long nextDiscoveryNanos;
        boolean dirtyCheckpoint;

        StreamState(
                Kind kind,
                int slot,
                int sourceStreamId,
                int replayStreamId,
                Subscription subscription,
                AeronCheckpoint restored) {
            this.kind = kind;
            this.slot = slot;
            this.sourceStreamId = sourceStreamId;
            this.replayStreamId = replayStreamId;
            this.subscription = subscription;
            if (restored != null) {
                this.recordingId = restored.recordingId();
                this.position = restored.position();
            }
            this.assembler = new FragmentAssembler(
                    (buffer, offset, length, header) ->
                            ArchiveReplayConsumer.this.onFragment(
                                    this, buffer, offset, length, header));
        }
    }

    private record Choice(HistoryArchive.RecordingInfo recording, long position) {
    }

    private static final class PendingBatch {
        final StreamState stream;
        final byte[] payload;
        final long nextPosition;

        PendingBatch(StreamState stream, byte[] payload, long nextPosition) {
            this.stream = stream;
            this.payload = payload;
            this.nextPosition = nextPosition;
        }
    }

    private final HistoryArchive archive;
    private final OrderHistoryWriter orderWriter;
    private final TradeHistoryWriter tradeWriter;
    private final FundsFlowWriter fundsFlowWriter;
    /** 单线程回放（history-archive-replay）：资金流水记录池与复用批次列表。 */
    private final FundsFlowRecordPool fundsFlowRecordPool =
            new FundsFlowRecordPool(FundsFlowBatchCodec.MAX_RECORDS);
    private final List<FundsFlowRecord> fundsFlowScratch =
            new ArrayList<>(FundsFlowBatchCodec.MAX_RECORDS);
    private final OrderHistoryRecordPool orderHistoryRecordPool =
            new OrderHistoryRecordPool(OrderHistoryBatchCodec.MAX_RECORDS);
    private final List<OrderHistoryRecord> orderHistoryScratch =
            new ArrayList<>(OrderHistoryBatchCodec.MAX_RECORDS);
    private final TradeHistoryRecordPool tradeHistoryRecordPool =
            new TradeHistoryRecordPool(TradeHistoryBatchCodec.MAX_RECORDS);
    private final List<TradeHistoryRecord> tradeHistoryScratch =
            new ArrayList<>(TradeHistoryBatchCodec.MAX_RECORDS);
    private final AeronCheckpointStore checkpointStore;
    private final long retryBackoffNanos;
    private final StreamState[] states;
    private final Thread thread;
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicLong writeRetries = new AtomicLong();
    private final AtomicLong checkpointFailures = new AtomicLong();
    private volatile boolean running = true;
    private long nextCheckpointAttemptNanos;
    private PendingBatch pending;

    public ArchiveReplayConsumer(
            Aeron aeron,
            HistoryArchive archive,
            HistoryArchiveConfig archiveConfig,
            int[] orderHistoryStreams,
            int[] tradeStreams,
            int fundsFlowStream,
            OrderHistoryWriter orderWriter,
            TradeHistoryWriter tradeWriter,
            FundsFlowWriter fundsFlowWriter,
            AeronCheckpointStore checkpointStore,
            long retryBackoffMs) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (archive == null) {
            throw new IllegalArgumentException("archive must not be null");
        }
        if (archiveConfig == null) {
            throw new IllegalArgumentException("archiveConfig must not be null");
        }
        if (orderHistoryStreams == null || orderHistoryStreams.length == 0) {
            throw new IllegalArgumentException("orderHistoryStreams must not be empty");
        }
        if (tradeStreams == null || tradeStreams.length == 0) {
            throw new IllegalArgumentException("tradeStreams must not be empty");
        }
        if (fundsFlowStream <= 0) {
            throw new IllegalArgumentException("fundsFlowStream must be > 0: " + fundsFlowStream);
        }
        if (orderWriter == null || tradeWriter == null || fundsFlowWriter == null) {
            throw new IllegalArgumentException("writers must not be null");
        }
        if (checkpointStore == null) {
            throw new IllegalArgumentException("checkpointStore must not be null");
        }
        this.archive = archive;
        this.orderWriter = orderWriter;
        this.tradeWriter = tradeWriter;
        this.fundsFlowWriter = fundsFlowWriter;
        this.checkpointStore = checkpointStore;
        this.retryBackoffNanos = Math.max(10L, retryBackoffMs) * 1_000_000L;

        Map<Integer, AeronCheckpoint> restored = Map.of();
        try {
            restored = checkpointStore.load();
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING,
                    "load aeron_checkpoint failed, replay from archive start: {0}", e.getMessage());
        }

        List<StreamState> built = new ArrayList<>(
                orderHistoryStreams.length + tradeStreams.length + 1);
        Set<Integer> replayStreamIds = new HashSet<>();
        Set<Integer> sourceStreamIds = new HashSet<>();
        for (int streamId : orderHistoryStreams) {
            sourceStreamIds.add(streamId);
        }
        for (int streamId : tradeStreams) {
            sourceStreamIds.add(streamId);
        }
        sourceStreamIds.add(fundsFlowStream);
        try {
            for (int slot = 0; slot < orderHistoryStreams.length; slot++) {
                int sourceStreamId = orderHistoryStreams[slot];
                int replayStreamId = archiveConfig.orderReplayStreamBase() + slot;
                built.add(newStreamState(
                        Kind.ORDER_HISTORY, slot, sourceStreamId, replayStreamId,
                        aeron, archiveConfig.replayChannel(), restored.get(sourceStreamId),
                        sourceStreamIds, replayStreamIds));
            }
            for (int slot = 0; slot < tradeStreams.length; slot++) {
                int sourceStreamId = tradeStreams[slot];
                int replayStreamId = archiveConfig.tradeReplayStreamBase() + slot;
                built.add(newStreamState(
                        Kind.TRADE, slot, sourceStreamId, replayStreamId,
                        aeron, archiveConfig.replayChannel(), restored.get(sourceStreamId),
                        sourceStreamIds, replayStreamIds));
            }
            built.add(newStreamState(
                    Kind.FUNDS_FLOW, SHARED_STREAM_SLOT, fundsFlowStream,
                    archiveConfig.fundsReplayStreamBase(),
                    aeron, archiveConfig.replayChannel(), restored.get(fundsFlowStream),
                    sourceStreamIds, replayStreamIds));
        } catch (RuntimeException e) {
            for (StreamState state : built) {
                try {
                    state.subscription.close();
                } catch (RuntimeException ignored) {
                    // best effort
                }
            }
            throw e;
        }
        this.states = built.toArray(new StreamState[0]);
        this.thread = new Thread(this::run, "history-archive-replay");
        this.thread.setDaemon(true);

        // 构造阶段同步登记录制订阅，保证调用方随后创建的发布端一定能被录制到
        for (StreamState state : states) {
            ensureRecording(state);
        }
    }

    private StreamState newStreamState(
            Kind kind,
            int slot,
            int sourceStreamId,
            int replayStreamId,
            Aeron aeron,
            String replayChannel,
            AeronCheckpoint restored,
            Set<Integer> sourceStreamIds,
            Set<Integer> replayStreamIds) {
        if (sourceStreamIds.contains(replayStreamId)) {
            throw new IllegalArgumentException(
                    "replay stream id collides with source stream id: " + replayStreamId);
        }
        if (!replayStreamIds.add(replayStreamId)) {
            throw new IllegalArgumentException(
                    "duplicate replay stream id: " + replayStreamId);
        }
        Subscription subscription = aeron.addSubscription(replayChannel, replayStreamId);
        return new StreamState(
                kind, slot, sourceStreamId, replayStreamId, subscription, restored);
    }

    public void start() {
        if (started.compareAndSet(false, true)) {
            thread.start();
        }
    }

    private void run() {
        IdleStrategy idle = AeronIdleStrategies.create();
        while (running) {
            int work = 0;
            try {
                if (pending != null) {
                    if (!retryPending()) {
                        sleepBackoff();
                        flushDirtyCheckpoints(false);
                        continue;
                    }
                    work++;
                }
                for (StreamState state : states) {
                    if (!running) {
                        break;
                    }
                    work += advanceStream(state);
                }
                for (StreamState state : states) {
                    if (!running || pending != null) {
                        break;
                    }
                    if (!state.replayActive) {
                        continue;
                    }
                    checkReplayHealth(state);
                    if (!state.replayActive) {
                        continue;
                    }
                    int fragments;
                    try {
                        fragments = state.subscription.poll(
                                state.assembler, POLL_FRAGMENTS);
                    } catch (RuntimeException e) {
                        LOG.log(Level.ERROR,
                                "archive replay poll failed: stream={0}", state.sourceStreamId, e);
                        clearReplay(state, true);
                        state.nextDiscoveryNanos = System.nanoTime() + retryBackoffNanos;
                        continue;
                    }
                    work += fragments;
                    if (pending == null) {
                        checkReplayHealth(state);
                    }
                }
                flushDirtyCheckpoints(false);
                idle.idle(work);
            } catch (RuntimeException e) {
                LOG.log(Level.ERROR, "history archive replay loop failed", e);
                sleepBackoff();
            }
        }
        flushDirtyCheckpoints(true);
    }

    /** 确保该 Stream 在 Archive 中登记了录制订阅（首次成功前每次循环重试）。 */
    private boolean ensureRecording(StreamState state) {
        if (state.recordingRequested) {
            return false;
        }
        try {
            archive.startRecording(state.sourceStreamId);
            state.recordingRequested = true;
            LOG.log(Level.INFO, "aeron archive recording requested: stream={0}",
                    Integer.toString(state.sourceStreamId));
            return true;
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "aeron archive startRecording failed: stream={0}: {1}",
                    state.sourceStreamId, e.getMessage());
            state.nextDiscoveryNanos = System.nanoTime() + retryBackoffNanos;
            return false;
        }
    }

    /** 没有活动回放时：按 checkpoint 发现应回放的 recording 并发起回放。 */
    private int advanceStream(StreamState state) {
        long now = System.nanoTime();
        if (!state.recordingRequested) {
            if (now < state.nextDiscoveryNanos) {
                return 0;
            }
            if (!ensureRecording(state)) {
                return 0;
            }
            now = System.nanoTime();
        }
        if (state.replayActive) {
            return 0;
        }
        if (now < state.nextDiscoveryNanos) {
            return 0;
        }
        state.nextDiscoveryNanos = now + DISCOVERY_INTERVAL_NANOS;
        List<HistoryArchive.RecordingInfo> recordings;
        try {
            recordings = archive.listRecordings(state.sourceStreamId);
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "aeron archive listRecordings failed: stream={0}: {1}",
                    state.sourceStreamId, e.getMessage());
            state.nextDiscoveryNanos = now + retryBackoffNanos;
            return 0;
        }
        if (recordings.isEmpty()) {
            return 0;
        }
        Choice choice = chooseRecording(state, recordings);
        if (choice == null) {
            return 0;
        }
        HistoryArchive.RecordingInfo recording = choice.recording();
        long position = choice.position();
        if (state.recordingId != recording.recordingId() || state.position != position) {
            state.recordingId = recording.recordingId();
            state.position = position;
            state.dirtyCheckpoint = true;
        }
        try {
            long sessionId = archive.startReplay(
                    recording.recordingId(), position, state.replayStreamId);
            state.replayActive = true;
            state.replaySessionId = sessionId;
            state.replayImageSessionId = (int) sessionId;
            state.replayStopPosition = recording.stopPosition();
            state.replayImageSeen = false;
            state.replayStartedNanos = System.nanoTime();
            LOG.log(Level.INFO,
                    "aeron archive replay started: stream={0} recording={1} position={2} "
                            + "replayStream={3}",
                    state.sourceStreamId, Long.toString(recording.recordingId()),
                    Long.toString(position), Integer.toString(state.replayStreamId));
            return 1;
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING,
                    "aeron archive startReplay failed: stream={0} recording={1} position={2}: {3}",
                    state.sourceStreamId, Long.toString(recording.recordingId()),
                    Long.toString(position), e.getMessage());
            state.nextDiscoveryNanos = System.nanoTime() + retryBackoffNanos;
            return 0;
        }
    }

    /**
     * 根据 checkpoint 与 Archive 中的 recording 列表决定下一次回放的 recording 与起始位置。
     *
     * <ul>
     *   <li>无 checkpoint：从现有最早的 recording 起点回放（QuestDB DEDUP 保证幂等）；</li>
     *   <li>checkpoint 指向的 recording 已结束且位点到达 stopPosition：切到下一条 recording；</li>
     *   <li>checkpoint 指向的 recording 找不到（Archive 目录被清理/重建）：从可用的最早
     *       recording 重新开始，并记录 WARNING。</li>
     * </ul>
     */
    private Choice chooseRecording(
            StreamState state, List<HistoryArchive.RecordingInfo> recordings) {
        if (state.recordingId == NO_RECORDING) {
            return firstReplayable(recordings, 0);
        }
        int currentIndex = -1;
        for (int i = 0; i < recordings.size(); i++) {
            if (recordings.get(i).recordingId() == state.recordingId) {
                currentIndex = i;
                break;
            }
        }
        if (currentIndex >= 0) {
            HistoryArchive.RecordingInfo current = recordings.get(currentIndex);
            if (current.active()) {
                long position = Math.max(state.position, current.startPosition());
                return new Choice(current, position);
            }
            if (state.position < current.stopPosition()) {
                long position = Math.max(state.position, current.startPosition());
                if (position < current.stopPosition()) {
                    return new Choice(current, position);
                }
            }
            return firstReplayable(recordings, currentIndex + 1);
        }
        LOG.log(Level.WARNING,
                "aeron archive checkpoint recording missing, reset: stream={0} "
                        + "checkpointRecording={1} checkpointPosition={2} recordings={3}",
                state.sourceStreamId, Long.toString(state.recordingId),
                Long.toString(state.position), Integer.toString(recordings.size()));
        for (int i = 0; i < recordings.size(); i++) {
            HistoryArchive.RecordingInfo recording = recordings.get(i);
            if (recording.recordingId() >= state.recordingId
                    && !emptyStopped(recording)) {
                return new Choice(recording, recording.startPosition());
            }
        }
        return firstReplayable(recordings, 0);
    }

    private static Choice firstReplayable(
            List<HistoryArchive.RecordingInfo> recordings, int fromIndex) {
        for (int i = Math.max(0, fromIndex); i < recordings.size(); i++) {
            HistoryArchive.RecordingInfo recording = recordings.get(i);
            if (!emptyStopped(recording)) {
                return new Choice(recording, recording.startPosition());
            }
        }
        return null;
    }

    private static boolean emptyStopped(HistoryArchive.RecordingInfo recording) {
        return !recording.active() && recording.stopPosition() <= recording.startPosition();
    }

    private void checkReplayHealth(StreamState state) {
        long now = System.nanoTime();
        Image image = state.subscription.imageBySessionId(state.replayImageSessionId);
        if (image != null) {
            state.replayImageSeen = true;
        } else if (state.replayImageSeen) {
            // 回放 image 已排空并关闭：recording 停止/回放结束，重新发现下一条 recording
            LOG.log(Level.INFO,
                    "aeron archive replay completed: stream={0} recording={1} position={2}",
                    state.sourceStreamId, Long.toString(state.recordingId),
                    Long.toString(state.position));
            clearReplay(state, false);
            state.nextDiscoveryNanos = now;
            return;
        } else if (now - state.replayStartedNanos > REPLAY_IMAGE_CONNECT_TIMEOUT_NANOS) {
            LOG.log(Level.WARNING,
                    "aeron archive replay image timeout: stream={0} session={1}",
                    state.sourceStreamId, Long.toString(state.replaySessionId));
            clearReplay(state, true);
            state.nextDiscoveryNanos = now + retryBackoffNanos;
            return;
        }
        if (state.replayActive
                && state.replayStopPosition != AeronArchive.NULL_POSITION
                && state.position >= state.replayStopPosition) {
            LOG.log(Level.INFO,
                    "aeron archive replay reached stopPosition: stream={0} recording={1} "
                            + "position={2}",
                    state.sourceStreamId, Long.toString(state.recordingId),
                    Long.toString(state.position));
            clearReplay(state, true);
            state.nextDiscoveryNanos = now;
        }
    }

    private void clearReplay(StreamState state, boolean stopRemote) {
        long sessionId = state.replaySessionId;
        state.replayActive = false;
        state.replaySessionId = 0L;
        state.replayImageSessionId = 0;
        state.replayStopPosition = AeronArchive.NULL_POSITION;
        state.replayImageSeen = false;
        if (stopRemote && sessionId != 0L) {
            archive.stopReplay(sessionId);
        }
    }

    private void onFragment(
            StreamState state,
            DirectBuffer buffer,
            int offset,
            int length,
            Header header) {
        if (!running || pending != null || !state.replayActive) {
            return;
        }
        if (header.sessionId() != state.replayImageSessionId) {
            return; // 上一次回放残留 image 的消息
        }
        if (length <= 0) {
            return;
        }
        long nextPosition = header.position();
        if (nextPosition <= state.position) {
            return;
        }
        byte[] payload = new byte[length];
        buffer.getBytes(offset, payload);
        try {
            int recordsWritten = writeBatch(state, payload);
            if (recordsWritten < 0) {
                state.decodeErrors.incrementAndGet();
                advancePosition(state, nextPosition, 0, 0);
            } else {
                advancePosition(state, nextPosition, 1, recordsWritten);
            }
            checkpointAfterBatch(state);
        } catch (QuestDbException e) {
            pending = new PendingBatch(state, payload, nextPosition);
            LOG.log(Level.WARNING,
                    "questdb write failed, keep replay batch pending: stream={0} position={1}: {2}",
                    state.sourceStreamId, Long.toString(nextPosition), e.getMessage());
        }
    }

    /**
     * 解码并持久化一个历史批次。
     *
     * @return 写入的记录数；解码/校验失败返回 -1（调用方跳过并前进位点）
     * @throws QuestDbException QuestDB 写入失败（调用方保留批次稍后重试）
     */
    private int writeBatch(StreamState state, byte[] payload) {
        return switch (state.kind) {
            case ORDER_HISTORY -> writeOrderHistoryBatch(state, payload);
            case TRADE -> writeTradeBatch(state, payload);
            case FUNDS_FLOW -> writeFundsFlowBatch(state, payload);
        };
    }

    private int writeOrderHistoryBatch(StreamState state, byte[] payload) {
        int slot;
        try {
            slot = OrderHistoryBatchCodec.decodeInto(
                    payload, orderHistoryScratch, orderHistoryRecordPool);
        } catch (RuntimeException e) {
            orderHistoryScratch.clear();
            orderHistoryRecordPool.reset();
            LOG.log(Level.ERROR,
                    "archive replay: invalid order_history batch on stream {0}",
                    state.sourceStreamId, e);
            return -1;
        }
        try {
            if (slot != state.slot) {
                LOG.log(Level.WARNING,
                        "archive replay: order_history batch slot mismatch expected={0} actual={1}",
                        state.slot, slot);
                return -1;
            }
            if (orderHistoryScratch.isEmpty()) {
                return 0;
            }
            if (!orderWriter.tryWrite(orderHistoryScratch)) {
                throw new QuestDbException("order_history write failed");
            }
            return orderHistoryScratch.size();
        } finally {
            // tryWrite 返回（含失败重试前）后不再持有记录引用，整批归还池；失败重试按 payload 重新解码。
            orderHistoryScratch.clear();
            orderHistoryRecordPool.reset();
        }
    }

    private int writeTradeBatch(StreamState state, byte[] payload) {
        int slot;
        try {
            slot = TradeHistoryBatchCodec.decodeInto(
                    payload, tradeHistoryScratch, tradeHistoryRecordPool);
        } catch (RuntimeException e) {
            tradeHistoryScratch.clear();
            tradeHistoryRecordPool.reset();
            LOG.log(Level.ERROR,
                    "archive replay: invalid mf_trade batch on stream {0}",
                    state.sourceStreamId, e);
            return -1;
        }
        try {
            if (slot != state.slot) {
                LOG.log(Level.WARNING,
                        "archive replay: mf_trade batch slot mismatch expected={0} actual={1}",
                        state.slot, slot);
                return -1;
            }
            if (tradeHistoryScratch.isEmpty()) {
                return 0;
            }
            if (!tradeWriter.tryWrite(tradeHistoryScratch)) {
                throw new QuestDbException("mf_trade write failed");
            }
            return tradeHistoryScratch.size();
        } finally {
            tradeHistoryScratch.clear();
            tradeHistoryRecordPool.reset();
        }
    }

    private int writeFundsFlowBatch(StreamState state, byte[] payload) {
        try {
            FundsFlowBatchCodec.decodeInto(payload, fundsFlowScratch, fundsFlowRecordPool);
        } catch (RuntimeException e) {
            fundsFlowScratch.clear();
            fundsFlowRecordPool.reset();
            LOG.log(Level.ERROR,
                    "archive replay: invalid mf_funds_flow batch on stream {0}",
                    state.sourceStreamId, e);
            return -1;
        }
        try {
            if (fundsFlowScratch.isEmpty()) {
                return 0;
            }
            if (!fundsFlowWriter.tryWrite(fundsFlowScratch)) {
                throw new QuestDbException("mf_funds_flow write failed");
            }
            return fundsFlowScratch.size();
        } finally {
            // tryWrite 返回（含失败重试前）后不再持有记录引用，整批归还池；失败重试会按 payload 重新解码。
            fundsFlowScratch.clear();
            fundsFlowRecordPool.reset();
        }
    }

    private boolean retryPending() {
        PendingBatch batch = pending;
        if (batch == null) {
            return true;
        }
        try {
            int recordsWritten = writeBatch(batch.stream, batch.payload);
            if (recordsWritten < 0) {
                batch.stream.decodeErrors.incrementAndGet();
                advancePosition(batch.stream, batch.nextPosition, 0, 0);
            } else {
                advancePosition(batch.stream, batch.nextPosition, 1, recordsWritten);
            }
            pending = null;
            writeRetries.incrementAndGet();
            checkpointAfterBatch(batch.stream);
            return true;
        } catch (QuestDbException e) {
            LOG.log(Level.WARNING,
                    "questdb still unavailable, keep replay batch pending: stream={0}: {1}",
                    batch.stream.sourceStreamId, e.getMessage());
            return false;
        }
    }

    private void advancePosition(
            StreamState state, long nextPosition, long batches, long records) {
        state.position = nextPosition;
        if (batches > 0) {
            state.batches.addAndGet(batches);
            state.records.addAndGet(records);
        }
        state.dirtyCheckpoint = true;
    }

    /**
     * 每插入完一批记录后立即更新该 Stream 的 checkpoint（一批一次，不等下一轮循环合并）。
     * 保存失败时保留 dirty 标记，由后续循环/关闭时重试。
     */
    private void checkpointAfterBatch(StreamState state) {
        if (!state.dirtyCheckpoint) {
            return;
        }
        long now = System.nanoTime();
        if (now < nextCheckpointAttemptNanos) {
            return;
        }
        if (!saveDirtyCheckpoint(state)) {
            nextCheckpointAttemptNanos = now + retryBackoffNanos;
        }
    }

    private boolean saveDirtyCheckpoint(StreamState state) {
        AeronCheckpoint checkpoint = new AeronCheckpoint(
                state.sourceStreamId, state.kind.wireName(),
                state.recordingId, state.position);
        try {
            checkpointStore.save(checkpoint);
            state.dirtyCheckpoint = false;
            return true;
        } catch (RuntimeException e) {
            checkpointFailures.incrementAndGet();
            LOG.log(Level.WARNING,
                    "aeron_checkpoint save failed: stream={0}: {1}",
                    state.sourceStreamId, e.getMessage());
            return false;
        }
    }

    private void flushDirtyCheckpoints(boolean force) {
        long now = System.nanoTime();
        if (!force && now < nextCheckpointAttemptNanos) {
            return;
        }
        boolean failed = false;
        for (StreamState state : states) {
            if (!state.dirtyCheckpoint) {
                continue;
            }
            if (!saveDirtyCheckpoint(state)) {
                failed = true;
                break;
            }
        }
        nextCheckpointAttemptNanos = failed ? System.nanoTime() + retryBackoffNanos : 0L;
    }

    private void sleepBackoff() {
        long deadline = System.nanoTime() + retryBackoffNanos;
        while (running) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                return;
            }
            LockSupport.parkNanos(Math.min(remaining, 50_000_000L));
        }
    }

    public String orderHistoryStatusJson() {
        return statusJson(Kind.ORDER_HISTORY);
    }

    public String tradeHistoryStatusJson() {
        return statusJson(Kind.TRADE);
    }

    public String fundsFlowStatusJson() {
        return statusJson(Kind.FUNDS_FLOW);
    }

    /** 供 {@code /aeron-archive} 观测：聚合计数 + 每个源 Stream 的 checkpoint 与状态。 */
    public String statusJson() {
        return statusJson(null);
    }

    private String statusJson(Kind filter) {
        long batches = 0L;
        long records = 0L;
        long decodeErrors = 0L;
        StringBuilder streams = new StringBuilder("[");
        boolean first = true;
        for (StreamState state : states) {
            if (filter != null && state.kind != filter) {
                continue;
            }
            batches += state.batches.get();
            records += state.records.get();
            decodeErrors += state.decodeErrors.get();
            if (!first) {
                streams.append(',');
            }
            first = false;
            streams.append("{\"slot\":").append(state.slot)
                    .append(",\"kind\":\"").append(state.kind.wireName()).append('"')
                    .append(",\"stream\":").append(state.sourceStreamId)
                    .append(",\"replayStream\":").append(state.replayStreamId)
                    .append(",\"recordingId\":").append(state.recordingId)
                    .append(",\"position\":").append(state.position)
                    .append(",\"replaying\":").append(state.replayActive)
                    .append(",\"batches\":").append(state.batches.get())
                    .append(",\"records\":").append(state.records.get())
                    .append(",\"decodeErrors\":").append(state.decodeErrors.get())
                    .append('}');
        }
        streams.append(']');
        return "{\"batches\":" + batches
                + ",\"records\":" + records
                + ",\"decodeErrors\":" + decodeErrors
                + ",\"writeRetries\":" + writeRetries.get()
                + ",\"checkpointFailures\":" + checkpointFailures.get()
                + ",\"streams\":" + streams + "}";
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        running = false;
        if (started.get()) {
            try {
                thread.join(5_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        flushDirtyCheckpoints(true);
        for (StreamState state : states) {
            if (state.replaySessionId != 0L) {
                archive.stopReplay(state.replaySessionId);
                state.replaySessionId = 0L;
            }
        }
        for (StreamState state : states) {
            try {
                state.subscription.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
    }
}
