package com.exchange.admin.rpc;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.transport.aeron.OrderQueryClient;
import jakarta.annotation.PreDestroy;
import java.nio.file.Path;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Admin 的实时委托查询实现：通过 Aeron 查询流访问 Order 服务的只读索引。
 *
 * <p>连接惰性建立：Order 服务未启动时 admin 其它接口仍可用，只有实时委托查询返回 503。</p>
 */
@Component
public class AeronOrderQueryPort implements OrderQueryPort, AutoCloseable {

    private final boolean enabled;
    private final Path aeronDir;
    private final String channel;
    private final int queryStream;
    private final int replyStream;
    private final long timeoutMillis;
    private final Object connectionLock = new Object();
    private volatile OrderQueryClient client;

    public AeronOrderQueryPort(
            @Value("${exchange.admin.order-query.enabled:true}") boolean enabled,
            @Value("${exchange.admin.order-query.aeron-dir:./data/aeron}") String aeronDir,
            @Value("${exchange.admin.order-query.channel:aeron:ipc}") String channel,
            @Value("${exchange.admin.order-query.query-stream:1500}") int queryStream,
            @Value("${exchange.admin.order-query.reply-stream:1501}") int replyStream,
            @Value("${exchange.admin.order-query.timeout-ms:1500}") long timeoutMillis) {
        if (queryStream <= 0 || replyStream <= 0) {
            throw new IllegalArgumentException("order-query stream ids must be positive");
        }
        this.enabled = enabled;
        this.aeronDir = Path.of(aeronDir);
        this.channel = channel;
        this.queryStream = queryStream;
        this.replyStream = replyStream;
        this.timeoutMillis = timeoutMillis;
    }

    @Override
    public OrderQueryResult query(OrderQueryRequest request) {
        if (!enabled) {
            throw new OrderQueryUnavailableException(
                    "委托查询通道已关闭（exchange.admin.order-query.enabled=false）");
        }
        OrderQueryClient active = client();
        try {
            return active.queryAdmin(request);
        } catch (RuntimeException e) {
            throw new OrderQueryUnavailableException(
                    "委托查询失败：" + (e.getMessage() == null ? e : e.getMessage()), e);
        }
    }

    private OrderQueryClient client() {
        OrderQueryClient active = client;
        if (active != null) {
            return active;
        }
        synchronized (connectionLock) {
            if (client == null) {
                try {
                    client = OrderQueryClient.open(
                            aeronDir, channel, queryStream, replyStream, timeoutMillis);
                } catch (RuntimeException e) {
                    throw new OrderQueryUnavailableException(
                            "无法连接委托查询服务（aeron.dir=" + aeronDir
                                    + "，请先启动 aeron driver / order 服务）", e);
                }
            }
            return client;
        }
    }

    @Override
    @PreDestroy
    public void close() {
        synchronized (connectionLock) {
            if (client != null) {
                try {
                    client.close();
                } catch (RuntimeException ignored) {
                    // best effort
                }
                client = null;
            }
        }
    }
}
