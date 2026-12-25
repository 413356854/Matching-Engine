package com.exchange.wal.metrics;

import io.aeron.Aeron;
import io.aeron.AeronCounters;
import io.aeron.driver.status.StreamCounter;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.agrona.concurrent.status.CountersReader;

/**
 * 主链 Aeron 传输队列的积压指标。
 *
 * <p>Aeron 的发布位置、发布窗口上限和订阅位置都保存在 MediaDriver 的 status counters 中。
 * 各服务通过 {@link Aeron#countersReader()} 读取同一组计数器：本类按 streamId 找出
 * {@code pub-pos}、{@code pub-lmt} 与 {@code sub-pos}，用
 * {@code 最新发布位置 - 最慢订阅位置} 计算未消费字节，用
 * {@code 发布窗口上限 - 最慢订阅位置} 作为当前流控窗口（{@code capacity}）。</p>
 *
 * <p>这些指标按需采样，不启动后台线程；{@link #close()} 只注销本实例注册的队列名。
 * 未找到发布端或订阅端计数器时返回 {@code size=-1, capacity=-1}，前端展示为“未连接”。
 * 当前主链全部使用同一个 Aeron channel，因此这里只按 streamId 匹配计数器。</p>
 *
 * <p>计数器 key 的字段布局来自 Aeron 1.54.4 的
 * {@link StreamCounter}；升级 Aeron 时需要复核。</p>
 */
public final class AeronStreamQueueMetrics implements AutoCloseable {

    private static final int KEY_MIN_LENGTH = StreamCounter.STREAM_ID_OFFSET + Integer.BYTES;

    /** 一条被监控的 Aeron 流：队列名与 streamId。 */
    public record StreamQueue(String name, int streamId) {

        public StreamQueue {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("queue name must not be blank");
            }
            if (streamId <= 0) {
                throw new IllegalArgumentException("streamId must be positive: " + streamId);
            }
        }
    }

    private record Sample(long size, int capacity) {
        private static final Sample UNAVAILABLE = new Sample(-1L, -1);
    }

    private final Aeron aeron;
    private final List<StreamQueue> streams;
    private final AtomicBoolean closed = new AtomicBoolean();

    /**
     * 注册一组 Aeron 传输队列并开始按需采样。
     *
     * @param aeron 已连接到 MediaDriver 的客户端
     * @param streams 队列名与 streamId；名称在同一实例内必须唯一
     */
    public AeronStreamQueueMetrics(Aeron aeron, List<StreamQueue> streams) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (streams == null) {
            throw new IllegalArgumentException("streams must not be null");
        }
        Set<String> names = new HashSet<>();
        for (StreamQueue stream : streams) {
            if (stream == null) {
                throw new IllegalArgumentException("stream queue must not be null");
            }
            if (!names.add(stream.name())) {
                throw new IllegalArgumentException("duplicate queue name: " + stream.name());
            }
        }
        this.aeron = aeron;
        this.streams = List.copyOf(streams);
        for (StreamQueue stream : this.streams) {
            QueueMetricsRegistry.register(QueueMetrics.of(
                    stream.name(),
                    () -> sample(stream.streamId()).size(),
                    () -> sample(stream.streamId()).capacity()));
        }
    }

    private Sample sample(int streamId) {
        if (closed.get()) {
            return Sample.UNAVAILABLE;
        }
        try {
            CountersReader reader = aeron.countersReader();
            long[] publisherPosition = {Long.MIN_VALUE};
            long[] publisherLimit = {Long.MIN_VALUE};
            long[] subscriberPosition = {Long.MAX_VALUE};
            reader.forEach((counterId, typeId, keyBuffer, label) -> {
                if (typeId != AeronCounters.DRIVER_PUBLISHER_POS_TYPE_ID
                        && typeId != AeronCounters.DRIVER_PUBLISHER_LIMIT_TYPE_ID
                        && typeId != AeronCounters.DRIVER_SUBSCRIBER_POSITION_TYPE_ID) {
                    return;
                }
                if (keyBuffer == null
                        || keyBuffer.capacity() < KEY_MIN_LENGTH
                        || keyBuffer.getInt(StreamCounter.STREAM_ID_OFFSET) != streamId) {
                    return;
                }
                long value = reader.getCounterValue(counterId);
                if (typeId == AeronCounters.DRIVER_PUBLISHER_POS_TYPE_ID) {
                    publisherPosition[0] = Math.max(publisherPosition[0], value);
                } else if (typeId == AeronCounters.DRIVER_PUBLISHER_LIMIT_TYPE_ID) {
                    publisherLimit[0] = Math.max(publisherLimit[0], value);
                } else {
                    subscriberPosition[0] = Math.min(subscriberPosition[0], value);
                }
            });
            if (publisherPosition[0] == Long.MIN_VALUE
                    || publisherLimit[0] == Long.MIN_VALUE
                    || subscriberPosition[0] == Long.MAX_VALUE) {
                return Sample.UNAVAILABLE;
            }
            long size = Math.max(0L, publisherPosition[0] - subscriberPosition[0]);
            long capacity = Math.max(size, publisherLimit[0] - subscriberPosition[0]);
            if (capacity <= 0L) {
                return Sample.UNAVAILABLE;
            }
            int intCapacity = capacity > Integer.MAX_VALUE
                    ? Integer.MAX_VALUE
                    : (int) capacity;
            return new Sample(size, intCapacity);
        } catch (RuntimeException e) {
            // driver 正在关闭或计数器暂时不可读；下一次采样会恢复。
            return Sample.UNAVAILABLE;
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        for (StreamQueue stream : streams) {
            QueueMetricsRegistry.unregister(stream.name());
        }
    }
}
