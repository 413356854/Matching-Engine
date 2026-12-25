package com.exchange.history;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * QuestDB 版 {@link AeronCheckpointStore}：
 *
 * <ul>
 *   <li>启动读取走 PG 线协议（{@link PgWireClient}）查询 {@code aeron_checkpoint}；</li>
 *   <li>位点更新走 ILP/TCP 写入 {@code aeron_checkpoint}，DEDUP UPSERT 覆盖每个 Stream 的唯一行。</li>
 * </ul>
 *
 * <p>指定时间戳列 {@code ts} 取固定值 {@code base + streamId}：只有时间戳不变，QuestDB 的
 * {@code DEDUP UPSERT KEYS(ts, stream_id)} 才会把新位点覆盖到同一行；真实更新时间写在
 * {@code updated_at} 列用于观测。</p>
 */
public final class QuestDbAeronCheckpointStore implements AeronCheckpointStore {

    private static final Logger LOG = System.getLogger(QuestDbAeronCheckpointStore.class.getName());

    /** 固定指定时间戳基准（微秒）；加 streamId 后每个 Stream 一行且互不冲突。 */
    static final long CHECKPOINT_TS_BASE_MICROS = 1_700_000_000_000_000L;

    private final QuestDbConfig config;
    private final AtomicLong saved = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong reconnects = new AtomicLong();
    private long nextConnectNanos;
    private Socket socket;
    private OutputStream out;

    public QuestDbAeronCheckpointStore(QuestDbConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        this.config = config;
    }

    @Override
    public Map<Integer, AeronCheckpoint> load() {
        try (PgWireClient client = PgWireClient.connect(config)) {
            return parse(client.query("select stream_id, kind, recording_id, position from "
                    + HistoryTables.AERON_CHECKPOINT));
        }
    }

    static Map<Integer, AeronCheckpoint> parse(PgWireClient.ResultSet result) {
        Map<Integer, AeronCheckpoint> checkpoints = new HashMap<>();
        if (result == null) {
            return checkpoints;
        }
        for (List<String> row : result.rows()) {
            if (row.size() < 4) {
                continue;
            }
            try {
                int streamId = Integer.parseInt(row.get(0).trim());
                String kind = row.get(1) == null ? "" : row.get(1).trim();
                long recordingId = Long.parseLong(row.get(2).trim());
                long position = Long.parseLong(row.get(3).trim());
                if (streamId > 0 && !kind.isEmpty()) {
                    checkpoints.put(
                            streamId,
                            new AeronCheckpoint(streamId, kind, recordingId, position));
                }
            } catch (RuntimeException ignored) {
                // 跳过无法解析的行，避免一行坏数据阻塞整个服务启动
            }
        }
        return checkpoints;
    }

    static long checkpointTimestampMicros(int streamId) {
        return CHECKPOINT_TS_BASE_MICROS + streamId;
    }

    /** 生成一行 ILP：字段类型后缀与历史表一致（{@code i}=整型字段、{@code t}=微秒时间戳）。 */
    static String encodeLine(AeronCheckpoint checkpoint, long nowMicros) {
        StringBuilder out = new StringBuilder(160);
        out.append(HistoryTables.AERON_CHECKPOINT);
        out.append(",stream_id=").append(checkpoint.streamId());
        out.append(",kind=");
        IlpEncoder.escape(out, checkpoint.kind());
        out.append(" recording_id=").append(checkpoint.recordingId()).append('i')
                .append(",position=").append(checkpoint.position()).append('i')
                .append(",updated_at=").append(nowMicros).append('t')
                .append(' ').append(checkpointTimestampMicros(checkpoint.streamId()) * 1_000L)
                .append('\n');
        return out.toString();
    }

    @Override
    public synchronized void save(AeronCheckpoint checkpoint) {
        if (checkpoint == null) {
            throw new IllegalArgumentException("checkpoint must not be null");
        }
        if (!ensureConnected()) {
            failed.incrementAndGet();
            throw new QuestDbException("aeron_checkpoint ILP not connected");
        }
        String line = encodeLine(checkpoint, System.currentTimeMillis() * 1_000L);
        try {
            out.write(line.getBytes(StandardCharsets.UTF_8));
            out.flush();
            saved.incrementAndGet();
        } catch (IOException e) {
            failed.incrementAndGet();
            closeSocket();
            throw new QuestDbException(
                    "aeron_checkpoint write failed: " + e.getMessage(), e);
        }
    }

    public long savedCount() {
        return saved.get();
    }

    public long failedCount() {
        return failed.get();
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
            LOG.log(Level.INFO, "aeron_checkpoint store connected: {0}:{1}",
                    config.host(), config.ilpPort());
            return true;
        } catch (IOException e) {
            nextConnectNanos = now + config.reconnectBackoffMs() * 1_000_000L;
            LOG.log(Level.WARNING, "aeron_checkpoint store connect failed ({0}:{1}): {2}",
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
        LOG.log(Level.INFO, "aeron_checkpoint store closed: saved={0} failed={1} reconnects={2}",
                saved.get(), failed.get(), reconnects.get());
    }
}
