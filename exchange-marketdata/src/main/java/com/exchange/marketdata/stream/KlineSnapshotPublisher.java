package com.exchange.marketdata.stream;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineSnapshot;
import com.exchange.common.rpc.KlineSnapshotCodec;
import com.exchange.marketdata.kline.KlineUpdateHandler;
import io.aeron.Publication;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 最新 K 线推送发布器：把内存中发生变化的 K 线快照以 {@link KlineSnapshotCodec} 发到
 * {@code kline-aeron}（默认 Stream 1900），由 websocket 模块消费后随盘口帧推送给前端。
 *
 * <p>运行在 marketdata 的行情消费线程上：必须非阻塞。websocket 模块未启动（Aeron 无订阅者
 * 返回 {@code NOT_CONNECTED}）或短暂背压时直接计数丢弃，绝不能让行情消费停在推送队列上；
 * 下一笔行情聚合会再次发出更新后的完整快照。</p>
 */
public final class KlineSnapshotPublisher implements KlineUpdateHandler, AutoCloseable {

    private final Publication publication;
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong dropped = new AtomicLong();
    private UnsafeBuffer sendBuffer = new UnsafeBuffer(new byte[KlineSnapshotCodec.MESSAGE_LENGTH]);

    public KlineSnapshotPublisher(Publication publication) {
        if (publication == null) {
            throw new IllegalArgumentException("publication must not be null");
        }
        this.publication = publication;
    }

    @Override
    public void onKline(Kline kline) {
        if (kline == null) {
            return;
        }
        byte[] payload;
        try {
            payload = KlineSnapshotCodec.encode(KlineSnapshot.from(kline));
        } catch (RuntimeException ex) {
            // 非法快照只丢弃这一条，不影响行情消费线程。
            dropped.incrementAndGet();
            return;
        }
        if (sendBuffer.capacity() < payload.length) {
            sendBuffer = new UnsafeBuffer(new byte[payload.length]);
        }
        sendBuffer.putBytes(0, payload, 0, payload.length);
        long result = publication.offer(sendBuffer, 0, payload.length);
        if (result >= 0L) {
            published.incrementAndGet();
        } else {
            dropped.incrementAndGet();
        }
    }

    public int streamId() {
        return publication.streamId();
    }

    public long published() {
        return published.get();
    }

    public long dropped() {
        return dropped.get();
    }

    @Override
    public void close() {
        try {
            publication.close();
        } catch (RuntimeException ignored) {
            // best effort
        }
    }
}
