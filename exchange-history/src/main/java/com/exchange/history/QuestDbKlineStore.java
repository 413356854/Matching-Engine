package com.exchange.history;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineAnchor;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineRepository;
import com.exchange.common.kline.KlineStoreException;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * K 线持久化端口 {@link KlineRepository} 的 QuestDB 实现（移植自源实现的
 * {@code MarketDataRepository}，改用本项目 history 模块的 ILP/TCP 写入与 PG 线协议查询）。
 *
 * <ul>
 *   <li>写入：K 线快照 → {@code mf_kline}，锚点 → {@code mf_kline_anchor}，经 {@link IlpEncoder}
 *       编码为 InfluxDB Line Protocol 批量发送；两张表都用 DEDUP UPSERT 做幂等（同一 bucket /
 *       同一 {@code (symbol, interval)} 后写覆盖）；写失败抛出 {@link KlineStoreException}，
 *       由 marketdata 的刷新线程保留 pending 并在下一个间隔重试。</li>
 *   <li>读取：走 {@link PgWireClient}（每次查询新建连接，HTTP 线程与刷新线程可并发安全使用），
 *       用于启动 / 缓存未命中时恢复聚合位置与 K 线查询接口。</li>
 * </ul>
 */
public final class QuestDbKlineStore implements KlineRepository {

    private static final Logger LOG = System.getLogger(QuestDbKlineStore.class.getName());
    private static final int MAX_LIMIT = 1_000;

    private static final String SELECT_KLINE_COLUMNS =
            " symbol, symbol_id, bar_interval,"
                    + " cast(bucket_start as long) as bucket_start_micros,"
                    + " open_price, high_price, low_price, close_price,"
                    + " volume, amount, trade_count, source_slot, source_position";

    private final QuestDbConfig config;
    private final IlpEncoder encoder;
    private final StringBuilder batch = new StringBuilder(64 * 1024);
    private final AtomicLong writtenKlines = new AtomicLong();
    private final AtomicLong writtenAnchors = new AtomicLong();
    private final AtomicLong failedWrites = new AtomicLong();
    private final AtomicLong reconnects = new AtomicLong();
    private long nextConnectNanos;
    private Socket socket;
    private OutputStream out;

    public QuestDbKlineStore(QuestDbConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        this.config = config;
        this.encoder = new IlpEncoder(config);
    }

    @Override
    public synchronized void insertKlines(List<Kline> klines) {
        if (klines == null || klines.isEmpty()) {
            return;
        }
        if (!ensureConnected()) {
            failedWrites.incrementAndGet();
            throw new KlineStoreException("mf_kline ILP not connected");
        }
        batch.setLength(0);
        long updatedAtMicros = System.currentTimeMillis() * 1_000L;
        for (Kline kline : klines) {
            encoder.encodeKline(kline, updatedAtMicros, batch);
        }
        try {
            out.write(batch.toString().getBytes(StandardCharsets.UTF_8));
            out.flush();
            writtenKlines.addAndGet(klines.size());
        } catch (IOException e) {
            failedWrites.incrementAndGet();
            closeSocket();
            throw new KlineStoreException("mf_kline write failed: " + e.getMessage(), e);
        }
    }

    @Override
    public synchronized void upsertAnchors(List<KlineAnchor> anchors) {
        if (anchors == null || anchors.isEmpty()) {
            return;
        }
        if (!ensureConnected()) {
            failedWrites.incrementAndGet();
            throw new KlineStoreException("mf_kline_anchor ILP not connected");
        }
        batch.setLength(0);
        long updatedAtMicros = System.currentTimeMillis() * 1_000L;
        for (KlineAnchor anchor : anchors) {
            encoder.encodeKlineAnchor(anchor, updatedAtMicros, batch);
        }
        try {
            out.write(batch.toString().getBytes(StandardCharsets.UTF_8));
            out.flush();
            writtenAnchors.addAndGet(anchors.size());
        } catch (IOException e) {
            failedWrites.incrementAndGet();
            closeSocket();
            throw new KlineStoreException(
                    "mf_kline_anchor write failed: " + e.getMessage(), e);
        }
    }

    @Override
    public KlineAnchor findAnchor(int symbolId, KlineInterval interval) {
        String sql = "select symbol, symbol_id, bar_interval,"
                + " cast(bucket_start as long) as bucket_start_micros"
                + " from " + HistoryTables.KLINE_ANCHOR
                + " where symbol_id = " + symbolId
                + " and bar_interval = " + PgWireClient.literal(interval.label())
                + " order by updated_at desc"
                + " limit 1";
        try (PgWireClient client = PgWireClient.connect(config)) {
            PgWireClient.ResultSet result = client.query(sql);
            if (result.rows().isEmpty()) {
                return null;
            }
            List<String> row = result.rows().get(0);
            if (row.size() < 4) {
                return null;
            }
            int id = (int) longValue(row.get(1));
            String symbol = text(row.get(0));
            if (symbol.isEmpty()) {
                symbol = config.symbolName(id);
            }
            return new KlineAnchor(
                    id,
                    symbol,
                    KlineInterval.of(text(row.get(2))),
                    longValue(row.get(3)));
        } catch (RuntimeException e) {
            throw new KlineStoreException("mf_kline_anchor query failed: " + e.getMessage(), e);
        }
    }

    @Override
    public Kline findLatestKline(int symbolId, KlineInterval interval) {
        String sql = "select" + SELECT_KLINE_COLUMNS
                + " from " + HistoryTables.KLINE
                + " where symbol_id = " + symbolId
                + " and bar_interval = " + PgWireClient.literal(interval.label())
                + " order by bucket_start desc, updated_at desc"
                + " limit 1";
        List<Kline> rows = queryKlines(sql);
        return rows.isEmpty() ? null : rows.get(0);
    }

    @Override
    public List<Kline> findKlinesBetween(
            int symbolId, KlineInterval interval, long fromMicros, long toMicros) {
        String sql = "select" + SELECT_KLINE_COLUMNS
                + " from " + HistoryTables.KLINE
                + " where symbol_id = " + symbolId
                + " and bar_interval = " + PgWireClient.literal(interval.label())
                + " and bucket_start between cast(" + fromMicros + " as timestamp)"
                + " and cast(" + toMicros + " as timestamp)"
                + " order by bucket_start asc, updated_at desc";
        return queryKlines(sql);
    }

    @Override
    public List<Kline> findKlines(int symbolId, KlineInterval interval, int limit) {
        int safeLimit = clamp(limit);
        String sql = "select" + SELECT_KLINE_COLUMNS
                + " from ("
                + "select symbol, symbol_id, bar_interval, bucket_start,"
                + " open_price, high_price, low_price, close_price,"
                + " volume, amount, trade_count, source_slot, source_position, updated_at,"
                + " row_number() over (partition by bucket_start order by updated_at desc) as rn"
                + " from " + HistoryTables.KLINE
                + " where symbol_id = " + symbolId
                + " and bar_interval = " + PgWireClient.literal(interval.label())
                + ") where rn = 1"
                + " order by bucket_start desc"
                + " limit " + safeLimit;
        List<Kline> rows = queryKlines(sql);
        Collections.reverse(rows);
        return rows;
    }

    @Override
    public List<Kline> findRecentKlines(Integer symbolId, KlineInterval interval, int limit) {
        int safeLimit = clamp(limit);
        StringBuilder sql = new StringBuilder(512);
        sql.append("select").append(SELECT_KLINE_COLUMNS)
                .append(" from (")
                .append("select symbol, symbol_id, bar_interval, bucket_start,")
                .append(" open_price, high_price, low_price, close_price,")
                .append(" volume, amount, trade_count, source_slot, source_position, updated_at,")
                .append(" row_number() over (")
                .append("partition by symbol_id, bar_interval, bucket_start")
                .append(" order by updated_at desc) as rn")
                .append(" from ").append(HistoryTables.KLINE);
        List<String> conditions = new ArrayList<>(2);
        if (symbolId != null) {
            conditions.add("symbol_id = " + symbolId);
        }
        if (interval != null) {
            conditions.add("bar_interval = " + PgWireClient.literal(interval.label()));
        }
        if (!conditions.isEmpty()) {
            sql.append(" where ").append(String.join(" and ", conditions));
        }
        sql.append(") where rn = 1")
                .append(" order by bucket_start desc")
                .append(" limit ").append(safeLimit);
        return queryKlines(sql.toString());
    }

    @Override
    public long truncateKlines() {
        try (PgWireClient client = PgWireClient.connect(config)) {
            PgWireClient.ResultSet countResult = client.query(
                    "select count() from " + HistoryTables.KLINE);
            long count = 0L;
            if (!countResult.rows().isEmpty() && !countResult.rows().get(0).isEmpty()) {
                String raw = countResult.rows().get(0).get(0);
                if (raw != null && !raw.isBlank()) {
                    count = Long.parseLong(raw.trim());
                }
            }
            client.execute("truncate table " + HistoryTables.KLINE);
            client.execute("truncate table " + HistoryTables.KLINE_ANCHOR);
            return count;
        } catch (RuntimeException e) {
            throw new KlineStoreException("mf_kline truncate failed: " + e.getMessage(), e);
        }
    }

    private List<Kline> queryKlines(String sql) {
        try (PgWireClient client = PgWireClient.connect(config)) {
            PgWireClient.ResultSet result = client.query(sql);
            List<Kline> rows = new ArrayList<>(result.rows().size());
            for (List<String> row : result.rows()) {
                if (row.size() < 13) {
                    continue;
                }
                try {
                    int symbolId = (int) longValue(row.get(1));
                    String symbol = text(row.get(0));
                    if (symbol.isEmpty()) {
                        symbol = config.symbolName(symbolId);
                    }
                    rows.add(new Kline(
                            symbolId,
                            symbol,
                            KlineInterval.of(text(row.get(2))),
                            longValue(row.get(3)),
                            longValue(row.get(4)),
                            longValue(row.get(5)),
                            longValue(row.get(6)),
                            longValue(row.get(7)),
                            longValue(row.get(8)),
                            longValue(row.get(9)),
                            longValue(row.get(10)),
                            (int) longValue(row.get(11)),
                            longValue(row.get(12))));
                } catch (RuntimeException e) {
                    throw new KlineStoreException("invalid mf_kline row: " + row, e);
                }
            }
            return rows;
        } catch (RuntimeException e) {
            if (e instanceof KlineStoreException storeException) {
                throw storeException;
            }
            throw new KlineStoreException("mf_kline query failed: " + e.getMessage(), e);
        }
    }

    private static long longValue(String raw) {
        if (raw == null || raw.isBlank()) {
            return 0L;
        }
        return Long.parseLong(raw.trim());
    }

    private static String text(String raw) {
        return raw == null ? "" : raw.trim();
    }

    private static int clamp(int limit) {
        return Math.max(1, Math.min(limit, MAX_LIMIT));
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
            LOG.log(Level.INFO, "mf_kline store connected: {0}:{1}",
                    config.host(), Integer.toString(config.ilpPort()));
            return true;
        } catch (IOException e) {
            nextConnectNanos = now + config.reconnectBackoffMs() * 1_000_000L;
            LOG.log(Level.WARNING, "mf_kline store connect failed ({0}:{1}): {2}",
                    config.host(), Integer.toString(config.ilpPort()), e.getMessage());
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

    public long writtenKlines() {
        return writtenKlines.get();
    }

    public long writtenAnchors() {
        return writtenAnchors.get();
    }

    public long failedWrites() {
        return failedWrites.get();
    }

    public long reconnects() {
        return reconnects.get();
    }

    @Override
    public synchronized void close() {
        closeSocket();
        LOG.log(Level.INFO,
                "mf_kline store closed: klines={0} anchors={1} failed={2} reconnects={3}",
                Long.toString(writtenKlines.get()), Long.toString(writtenAnchors.get()),
                Long.toString(failedWrites.get()), Long.toString(reconnects.get()));
    }
}
