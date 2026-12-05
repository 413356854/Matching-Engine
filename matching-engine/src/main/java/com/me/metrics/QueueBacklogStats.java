package com.me.metrics;

import com.lmax.disruptor.RingBuffer;
import io.aeron.Image;
import io.aeron.Publication;
import io.aeron.Subscription;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 主链路队列堆积快照（按需采样）。
 *
 * <p>覆盖四段链路及各自的中间队列：
 * <ul>
 *   <li>{@code freeze-2002}：委托 → 账户冻结账单 Aeron（未消费字节）；</li>
 *   <li>{@code freeze-ack-2003}：账户 → 委托冻结回执 Aeron（未消费字节）；</li>
 *   <li>{@code settle-2004}：委托 → 账户清算账单 Aeron（未消费字节）；</li>
 *   <li>{@code freeze-sender} / {@code settle-sender}：两个单线程 FIFO 发送器的条目数；</li>
 *   <li>{@code order-ack-ring-0..7}：撮合 Disruptor 每个 ring 的未处理条目数。</li>
 * </ul>
 *
 * <p><b>不在后台线程采样</b>：只有调用 {@link #view()} 时（管理端 /api/v1/admin/queues 接口、快照排空检查）才读取一次各队列的 position / cursor / size，避免监控
 * 线程周期性触碰业务线程的缓存行。峰值也只在调用发生时更新，精度取决于调用频率
 * （监控页默认 5s 轮询）。
 *
 * <p>Aeron 堆积 = publication.position() − 订阅方最小 image.position()；
 * capacity = publication.positionLimit() − 已消费位置，即当前流控窗口（默认
 * term/2 = 8MiB）。FIFO / ring 的 depth 单位是条目。
 *
 * <p>{@code app.metrics.queues.enabled=false} 时只注册不读取，{@link #view()}
 * 返回空列表。
 */
@Component
public final class QueueBacklogStats {

    /** 委托 → 账户冻结账单（Aeron 2002）。 */
    public static final String AERON_FREEZE = "freeze-2002";
    /** 账户 → 委托冻结回执（Aeron 2003）。 */
    public static final String AERON_FREEZE_ACK = "freeze-ack-2003";
    /** 委托 → 账户清算账单（Aeron 2004）。 */
    public static final String AERON_SETTLE = "settle-2004";
    /** admin → 账户充值 / 提现命令（Aeron 2009）。 */
    public static final String AERON_DEPOSIT = "deposit-2009";
    /** admin → 序列号模块的 WAL append（Aeron 2008）。 */
    public static final String AERON_SEQ_ADMIN = "seq-admin-2008";
    /** 冻结发送器 → 序列号模块的 WAL append（Aeron 2001）。 */
    public static final String AERON_SEQ_FREEZE = "seq-freeze-2001";
    /** 清算发送器 → 序列号模块的 WAL append（Aeron 2001，与冻结共用 stream）。 */
    public static final String AERON_SEQ_SETTLE = "seq-settle-2001";
    /** 账户回执发送器 → 序列号模块的 WAL append（Aeron 2007）。 */
    public static final String AERON_SEQ_ACK = "seq-ack-2007";
    /** 水位查询请求（Aeron 2005）。 */
    public static final String AERON_SEQ_QUERY = "seq-query-2005";
    /** 水位查询响应（Aeron 2006）。 */
    public static final String AERON_SEQ_QUERY_RESP = "seq-query-resp-2006";
    /** 冻结单线程 FIFO 发送器队列。 */
    public static final String FIFO_FREEZE_SENDER = "freeze-sender";
    /** 清算单线程 FIFO 发送器队列。 */
    public static final String FIFO_SETTLE_SENDER = "settle-sender";
    /** order committer 的 SendPackage 队列。 */
    public static final String FIFO_ORDER_COMMIT = "order-committer";
    /** account committer 的 SendPackage 队列。 */
    public static final String FIFO_ACCOUNT_COMMIT = "account-committer";
    /** 下单入口 Disruptor ring。 */
    public static final String RING_ORDER_INGRESS = "order-ingress-ring";
    /** 撤单入口 Disruptor ring。 */
    public static final String RING_ORDER_CANCEL_INGRESS = "cancel-ingress-ring";
    /** 冻结回执撮合 Disruptor ring 名前缀，后接 ring 下标。 */
    public static final String RING_ORDER_ACK_PREFIX = "order-ack-ring-";

    private final boolean enabled;
    private final ConcurrentHashMap<String, QueueState> queues = new ConcurrentHashMap<>();

    public QueueBacklogStats(
            @Value("${app.metrics.queues.enabled:true}") boolean enabled) {
        this.enabled = enabled;
    }

    /** 注册 Aeron publication 端；与同名的 subscription 端合并成一条队列。 */
    public void registerPublication(String name, Publication publication) {
        if (enabled && publication != null) {
            queues.computeIfAbsent(name, ignored -> QueueState.aeron()).publication = publication;
        }
    }

    /** 注册 Aeron subscription 端；与同名的 publication 端合并成一条队列。 */
    public void registerSubscription(String name, Subscription subscription) {
        if (enabled && subscription != null) {
            queues.computeIfAbsent(name, ignored -> QueueState.aeron()).subscription =
                    subscription;
        }
    }

    /** 注册应用内单线程 FIFO 发送器队列。 */
    public void registerFifo(String name, ArrayBlockingQueue<?> queue) {
        if (enabled && queue != null) {
            queues.computeIfAbsent(name, ignored -> QueueState.fifo(queue));
        }
    }

    /** 注册 Disruptor ring。 */
    public void registerRing(String name, RingBuffer<?> ring) {
        if (enabled && ring != null) {
            queues.computeIfAbsent(name, ignored -> QueueState.ring(ring));
        }
    }

    /** 注册一个由业务线程维护的深度 gauge（如 account 在途批次数）。 */
    public void registerGauge(String name, LongSupplier depthSupplier, long capacity) {
        if (enabled && depthSupplier != null) {
            queues.computeIfAbsent(name, ignored -> QueueState.gauge(depthSupplier, capacity));
        }
    }

    /**
     * 读取一次所有队列的当前堆积并返回视图。
     *
     * <p>由调用方驱动，不启动后台采样线程；并发调用时各队列可能读到不同时刻的值。
     */
    public List<QueueBacklogView> view() {
        if (!enabled) {
            return List.of();
        }
        long nowMillis = System.currentTimeMillis();
        for (QueueState state : queues.values()) {
            state.sample(nowMillis);
        }
        List<QueueBacklogView> views = new ArrayList<>(queues.size());
        queues.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> views.add(entry.getValue().view(entry.getKey())));
        return views;
    }

    /** 清零峰值并保留当前堆积作为新基线。 */
    public void reset() {
        long nowMillis = System.currentTimeMillis();
        for (QueueState state : queues.values()) {
            state.reset(nowMillis);
        }
    }

    /**
     * 一条队列的堆积视图。
     *
     * @param kind              aeron / fifo / ring
     * @param unit              depth 的单位：bytes / items
     * @param depth             当前堆积（Aeron 未消费字节；FIFO / ring 条目数）
     * @param capacity          容量（Aeron 当前流控窗口字节；FIFO / ring 槽位数）
     * @param peakDepth         reset 以来 view() 观察到的最大堆积
     * @param peakAtMillis      峰值出现的墙钟时间；0 表示还没有样本
     * @param connected         Aeron 是否已有订阅 image；FIFO / ring 恒 true
     * @param sampledAtMillis   最近一次 view() 读取的墙钟时间
     */
    public record QueueBacklogView(String name, String kind, String unit, long depth,
                                   long capacity, long peakDepth, long peakAtMillis,
                                   boolean connected, long sampledAtMillis) {
    }

    private enum Kind {
        AERON, FIFO, RING, GAUGE;

        String label() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /**
     * 单条队列的注册信息与最近一次 view() 采样值。
     *
     * <p>读取由调用线程执行，可能与其他调用线程并发；字段保持 volatile，
     * 容忍偶发的不同步样本（监控用途，不参与业务判断以外的强一致决策）。
     */
    private static final class QueueState {

        private final Kind kind;
        private final ArrayBlockingQueue<?> fifo;
        private final RingBuffer<?> ring;
        private final LongSupplier gauge;
        private final long gaugeCapacity;
        private volatile Publication publication;
        private volatile Subscription subscription;

        private volatile long depth;
        private volatile long capacity = -1L;
        private volatile boolean connected;
        private volatile long peakDepth;
        private volatile long peakAtMillis;
        private volatile long sampledAtMillis;

        private QueueState(Kind kind, ArrayBlockingQueue<?> fifo, RingBuffer<?> ring,
                           LongSupplier gauge, long gaugeCapacity) {
            this.kind = kind;
            this.fifo = fifo;
            this.ring = ring;
            this.gauge = gauge;
            this.gaugeCapacity = gaugeCapacity;
        }

        static QueueState aeron() {
            return new QueueState(Kind.AERON, null, null, null, -1L);
        }

        static QueueState fifo(ArrayBlockingQueue<?> queue) {
            return new QueueState(Kind.FIFO, queue, null, null, -1L);
        }

        static QueueState ring(RingBuffer<?> buffer) {
            return new QueueState(Kind.RING, null, buffer, null, -1L);
        }

        static QueueState gauge(LongSupplier supplier, long capacity) {
            return new QueueState(Kind.GAUGE, null, null, supplier, capacity);
        }

        void sample(long nowMillis) {
            switch (kind) {
                case AERON -> sampleAeron();
                case FIFO -> {
                    depth = fifo.size();
                    capacity = depth + fifo.remainingCapacity();
                    connected = true;
                }
                case RING -> {
                    capacity = ring.getBufferSize();
                    depth = Math.max(0L, capacity - ring.remainingCapacity());
                    connected = true;
                }
                case GAUGE -> {
                    depth = Math.max(0L, gauge.getAsLong());
                    capacity = gaugeCapacity;
                    connected = true;
                }
            }
            sampledAtMillis = nowMillis;
            if (depth > peakDepth) {
                peakDepth = depth;
                peakAtMillis = nowMillis;
            }
        }

        private void sampleAeron() {
            Publication pub = publication;
            Subscription sub = subscription;
            if (pub == null || sub == null) {
                markDisconnected(pub);
                return;
            }
            try {
                int images = sub.imageCount();
                long consumed = Long.MAX_VALUE;
                long matched = Long.MIN_VALUE;
                long sessionId = pub.sessionId();
                int seen = 0;
                for (int index = 0; index < images; index++) {
                    Image image = sub.imageAtIndex(index);
                    if (image != null) {
                        long position = image.position();
                        if (sessionId != 0L && image.sessionId() == sessionId) {
                            matched = position;
                        }
                        consumed = Math.min(consumed, position);
                        seen++;
                    }
                }
                long published = pub.position();
                if (seen == 0) {
                    connected = false;
                    depth = 0L;
                    capacity = -1L;
                    return;
                }
                // 同一 stream 可能有多个 publication（2001 冻结 + 清算），按 sessionId
                // 匹配本条 publication 对应的 image；匹配不到时才退回所有 image 的最小位置。
                if (matched != Long.MIN_VALUE) {
                    consumed = matched;
                }
                long limit = pub.positionLimit();
                connected = true;
                depth = Math.max(0L, published - consumed);
                capacity = Math.max(depth, limit - consumed);
            } catch (RuntimeException e) {
                // publication / subscription 正在关闭：本样本标记为未连接，不刷日志。
                markDisconnected(pub);
            }
        }

        private void markDisconnected(Publication pub) {
            connected = false;
            depth = 0L;
            capacity = -1L;
        }

        void reset(long nowMillis) {
            sample(nowMillis);
            peakDepth = depth;
            peakAtMillis = nowMillis;
        }

        QueueBacklogView view(String name) {
            return new QueueBacklogView(name, kind.label(),
                    kind == Kind.AERON ? "bytes" : "items", depth, capacity, peakDepth,
                    peakAtMillis, connected, sampledAtMillis);
        }
    }
}
