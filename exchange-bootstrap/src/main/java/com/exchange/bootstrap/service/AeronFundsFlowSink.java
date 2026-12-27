package com.exchange.bootstrap.service;

import com.exchange.account.FundsFlowSink;
import com.exchange.common.history.FundsFlowRecord;
import com.exchange.common.history.FundsFlowRecordPool;
import com.exchange.common.rpc.FundsFlowBatchCodec;
import io.aeron.Publication;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 单个 Account Slot 的资金流水 Aeron 出口。
 *
 * <p>热路径（{@link #onFundsFlow}）只把流水记录拷入本 Slot 的待发列表；Account Worker 在每个
 * 入站 WAL 信封批次结束时调用 {@link #flushBatch()}，把本批记录按最多
 * {@link FundsFlowBatchCodec#MAX_RECORDS} 条封装为批次信封 offer 到共享的
 * {@code account-funds-flow-aeron} Publication。下游背压时阻塞重试，不静默丢弃（与 Order
 * 两条历史流一致）。多个 Account Slot 复用同一个 {@link Publication}（Aeron Publication
 * 支持多线程并发 offer），每个 Slot 各自持有待发列表、复用记录池与复用编码缓冲。</p>
 *
 * <p>资金流水记录通过 {@link FundsFlowRecordPool} 按批次复用：启动时预分配
 * {@code 2 × MAX_RECORDS} 个对象（一次入站信封最多 1000 条命令，每条 SETTLE 产生 2 行流水），
 * {@link #onFundsFlow} 原地写入池对象，{@link #flushBatch} 编码完成后统一归还。正常发送路径
 * 直接编码进本 Slot 的复用编码缓冲（{@link FundsFlowBatchCodec#MAX_ENVELOPE_LENGTH}）并
 * offer，不再分配批次 {@code byte[]}、不再经发送缓冲二次拷贝。记录与编码缓冲只在本 Slot
 * 线程内使用（回放与正常运行串行），不跨线程共享。</p>
 */
public final class AeronFundsFlowSink implements FundsFlowSink, AutoCloseable {

    private static final Logger LOG = System.getLogger(AeronFundsFlowSink.class.getName());

    /**
     * 单个入站信封最多 {@link FundsFlowBatchCodec#MAX_RECORDS} 条命令，其中每条 SETTLE_FILL
     * 产生 2 行流水（借记 + 贷记），因此一次 flush 的待发记录上限为 2 倍。
     */
    private static final int RECORD_POOL_CAPACITY = 2 * FundsFlowBatchCodec.MAX_RECORDS;

    private final Publication publication;
    private final int slot;
    private final List<FundsFlowRecord> pending = new ArrayList<>(RECORD_POOL_CAPACITY);
    private final FundsFlowRecordPool recordPool = new FundsFlowRecordPool(RECORD_POOL_CAPACITY);
    /** 复用编码缓冲：单帧最大（69,014 B），编码后直接 offer；Aeron offer 同步拷贝，返回后可复用。 */
    private final byte[] encodeBytes = new byte[FundsFlowBatchCodec.MAX_ENVELOPE_LENGTH];
    private final UnsafeBuffer encodeBuffer = new UnsafeBuffer(encodeBytes);
    private long sequence;
    private volatile boolean running = true;
    private long sentBatches;
    private long sentRecords;
    private long droppedRecords;
    /** 启动回放模式：把本应发往 Aeron 的资金流水批次改为暂存，完成通知后再写出。 */
    private final ThreadLocal<Consumer<AeronReplayOutput>> replayOutputs = new ThreadLocal<>();

    public AeronFundsFlowSink(Publication publication, int slot) {
        if (publication == null) {
            throw new IllegalArgumentException("publication must not be null");
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0");
        }
        this.publication = publication;
        this.slot = slot;
    }

    @Override
    public void onFundsFlow(
            long userId,
            int accountId,
            byte op,
            long orderId,
            long tradeId,
            long amount,
            long availableAfter,
            long frozenAfter,
            long occurredAtMicros) {
        if (!running) {
            droppedRecords++;
            return;
        }
        sequence++;
        long eventId = ((long) slot << 48) | (sequence & 0x0000_FFFF_FFFF_FFFFL);
        FundsFlowRecord record = recordPool.acquire();
        record.set(
                eventId, userId, accountId, op, orderId, tradeId,
                amount, availableAfter, frozenAfter, occurredAtMicros);
        pending.add(record);
    }

    @Override
    public void flushBatch() {
        if (pending.isEmpty()) {
            return;
        }
        try {
            Consumer<AeronReplayOutput> replayOutput = replayOutputs.get();
            if (replayOutput != null) {
                for (int from = 0; from < pending.size();
                        from += FundsFlowBatchCodec.MAX_RECORDS) {
                    int to = Math.min(pending.size(), from + FundsFlowBatchCodec.MAX_RECORDS);
                    byte[] envelope = FundsFlowBatchCodec.encode(
                            slot, pending.subList(from, to));
                    replayOutput.accept(new AeronReplayOutput(
                            slot, publication, envelope, false));
                }
                return;
            }
            for (int from = 0; from < pending.size();
                    from += FundsFlowBatchCodec.MAX_RECORDS) {
                int to = Math.min(pending.size(), from + FundsFlowBatchCodec.MAX_RECORDS);
                int length = FundsFlowBatchCodec.encodeInto(slot, pending, from, to, encodeBytes);
                if (offer(encodeBuffer, length)) {
                    sentBatches++;
                    sentRecords += to - from;
                } else {
                    droppedRecords += to - from;
                }
            }
        } finally {
            // encode 已把字段拷入 byte[] / 回放输出只保留 envelope 字节，记录可整批归还池。
            pending.clear();
            recordPool.reset();
        }
    }

    /** 只在当前启动恢复线程进入回放捕获模式；正常消费线程保持 null。 */
    void beginReplayOutputCapture(Consumer<AeronReplayOutput> outputs) {
        replayOutputs.set(outputs);
    }

    void endReplayOutputCapture() {
        replayOutputs.remove();
    }

    @Override
    public void clearBatch() {
        pending.clear();
        recordPool.reset();
    }

    private boolean offer(UnsafeBuffer buffer, int length) {
        while (running) {
            long result = publication.offer(buffer, 0, length);
            if (result >= 0L) {
                return true;
            }
            if (result == Publication.CLOSED) {
                return false;
            }
            // 背压/尚未连上 history 订阅：短暂 park 后无限重试，不静默丢弃资金流水批次。
            LockSupport.parkNanos(100_000L);
        }
        return false;
    }

    public int slot() {
        return slot;
    }

    public long sentBatches() {
        return sentBatches;
    }

    public long sentRecords() {
        return sentRecords;
    }

    public long droppedRecords() {
        return droppedRecords;
    }

    /** 停止重试（不关闭共享 Publication，由服务生命周期统一关闭）。 */
    @Override
    public void close() {
        running = false;
        LOG.log(Level.INFO,
                "account funds-flow sink stopped: slot={0} sentBatches={1} sentRecords={2} dropped={3}",
                Integer.toString(slot), Long.toString(sentBatches),
                Long.toString(sentRecords), Long.toString(droppedRecords));
    }
}
