package com.exchange.history;

import com.exchange.common.history.OrderHistoryRecord;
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
 * 把委托终态历史以 QuestDB ILP/TCP 批量写入 {@code order_history}。
 *
 * <p>由单个 history consumer 线程调用；写失败只计数并丢弃本批，按配置退避重连，
 * 不阻塞 Order 侧；Order 侧的生产背压只由 Aeron 队列容量自然约束。</p>
 */
public final class QuestDbOrderHistoryWriter implements OrderHistoryWriter {

    private static final Logger LOG = System.getLogger(QuestDbOrderHistoryWriter.class.getName());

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

    public QuestDbOrderHistoryWriter(QuestDbConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        this.config = config;
        this.encoder = new IlpEncoder(config);
    }

    @Override
    public synchronized void write(List<OrderHistoryRecord> records) {
        if (records == null || records.isEmpty()) {
            return;
        }
        if (!tryWriteLocked(records)) {
            dropped.addAndGet(records.size());
        }
    }

    /**
     * 写入一批委托终态历史；返回 false 表示本次未写入（连接失败或发送失败），
     * 由调用方决定丢弃或稍后重试。
     */
    @Override
    public synchronized boolean tryWrite(List<OrderHistoryRecord> records) {
        if (records == null || records.isEmpty()) {
            return true;
        }
        return tryWriteLocked(records);
    }

    private boolean tryWriteLocked(List<OrderHistoryRecord> records) {
        if (!ensureConnected()) {
            failedBatches.incrementAndGet();
            return false;
        }
        batch.setLength(0);
        for (OrderHistoryRecord record : records) {
            encoder.encodeOrderHistory(record, batch);
        }
        try {
            out.write(batch.toString().getBytes(StandardCharsets.UTF_8));
            out.flush();
            written.addAndGet(records.size());
            return true;
        } catch (IOException e) {
            failedBatches.incrementAndGet();
            LOG.log(Level.WARNING, "order_history batch failed ({0} rows): {1}",
                    records.size(), e.getMessage());
            closeSocket();
            return false;
        }
    }

    /** 已成功写入 QuestDB 的委托历史行数。 */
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
            LOG.log(Level.INFO, "order_history writer connected: {0}:{1}",
                    config.host(), config.ilpPort());
            return true;
        } catch (IOException e) {
            nextConnectNanos = now + config.reconnectBackoffMs() * 1_000_000L;
            LOG.log(Level.WARNING, "order_history writer connect failed ({0}:{1}): {2}",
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
        LOG.log(Level.INFO, "order_history writer closed: written={0} failedBatches={1} dropped={2}",
                written.get(), failedBatches.get(), dropped.get());
    }
}
