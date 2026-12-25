package com.exchange.history;

import com.exchange.common.history.FundsFlowRecord;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 把账户资金流水以 QuestDB ILP/TCP 批量写入 {@code mf_funds_flow}。
 *
 * <p>由单个 history consumer 线程调用；写失败只计数并返回 false，按配置退避重连，
 * 不阻塞 Account 侧；Account 侧的生产背压只由 Aeron 队列与 Archive 录制自然约束。
 * 每批记录全部成功写出后才由调用方推进 checkpoint。</p>
 */
public final class QuestDbFundsFlowWriter implements FundsFlowWriter {

    private static final Logger LOG = System.getLogger(QuestDbFundsFlowWriter.class.getName());

    private final QuestDbConfig config;
    private final IlpEncoder encoder;
    private final StringBuilder batch = new StringBuilder(64 * 1024);
    private final AtomicLong written = new AtomicLong();
    private final AtomicLong failedBatches = new AtomicLong();
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong reconnects = new AtomicLong();
    private long nextConnectNanos;
    private Socket socket;
    private OutputStream out;

    public QuestDbFundsFlowWriter(QuestDbConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        this.config = config;
        this.encoder = new IlpEncoder(config);
    }

    @Override
    public synchronized void write(List<FundsFlowRecord> records) {
        if (records == null || records.isEmpty()) {
            return;
        }
        if (!tryWriteLocked(records)) {
            dropped.addAndGet(records.size());
        }
    }

    /**
     * 写入一批资金流水；返回 false 表示本次未写入（连接失败或发送失败），
     * 由调用方决定丢弃或稍后重试。
     */
    @Override
    public synchronized boolean tryWrite(List<FundsFlowRecord> records) {
        if (records == null || records.isEmpty()) {
            return true;
        }
        return tryWriteLocked(records);
    }

    private boolean tryWriteLocked(List<FundsFlowRecord> records) {
        if (!ensureConnected()) {
            failedBatches.incrementAndGet();
            return false;
        }
        batch.setLength(0);
        for (FundsFlowRecord record : records) {
            encoder.encodeFundsFlow(record, batch);
        }
        try {
            out.write(batch.toString().getBytes(StandardCharsets.UTF_8));
            out.flush();
            written.addAndGet(records.size());
            return true;
        } catch (IOException e) {
            failedBatches.incrementAndGet();
            LOG.log(Level.WARNING, "mf_funds_flow batch failed ({0} rows): {1}",
                    records.size(), e.getMessage());
            closeSocket();
            return false;
        }
    }

    /** 已成功写入 QuestDB 的资金流水行数。 */
    public long writtenRows() {
        return written.get();
    }

    public long failedBatches() {
        return failedBatches.get();
    }

    public long droppedRows() {
        return dropped.get();
    }

    private boolean ensureConnected() {
        Socket current = socket;
        if (current != null && !current.isClosed()) {
            return true;
        }
        long now = System.nanoTime();
        if (now < nextConnectNanos) {
            return false;
        }
        try {
            Socket fresh = new Socket();
            fresh.connect(new InetSocketAddress(config.host(), config.ilpPort()),
                    config.connectTimeoutMs());
            fresh.setTcpNoDelay(true);
            fresh.setKeepAlive(true);
            socket = fresh;
            out = fresh.getOutputStream();
            reconnects.incrementAndGet();
            LOG.log(Level.INFO, "mf_funds_flow writer connected: {0}:{1}",
                    config.host(), config.ilpPort());
            return true;
        } catch (IOException e) {
            nextConnectNanos = now + config.reconnectBackoffMs() * 1_000_000L;
            LOG.log(Level.WARNING, "mf_funds_flow writer connect failed ({0}:{1}): {2}",
                    config.host(), config.ilpPort(), e.getMessage());
            return false;
        }
    }

    private void closeSocket() {
        Socket current = socket;
        socket = null;
        out = null;
        if (current != null) {
            try {
                current.close();
            } catch (IOException ignored) {
                // best effort
            }
        }
    }

    @Override
    public synchronized void close() {
        closeSocket();
        LOG.log(Level.INFO, "mf_funds_flow writer closed: written={0} failedBatches={1} dropped={2}",
                written.get(), failedBatches.get(), dropped.get());
    }
}
