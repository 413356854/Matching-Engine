package com.exchange.admin.rpc;

import com.exchange.common.routing.SlotRouter;
import com.exchange.common.rpc.AccountCommandBatchCodec;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.transport.aeron.AeronIdleStrategies;
import com.exchange.transport.aeron.AeronSupport;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import jakarta.annotation.PreDestroy;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 基于 Aeron 队列的充值通道实现（并行 Account Slot 版）。
 *
 * <p>充值命令写入 Account Settle WAL 队列（默认 {@code 3101}），由 WAL 模块落盘后按
 * {@code userId mod slotCount} 分发到对应 Account Slot 命令队列
 * （默认 {@code 2000 + slot}），回执走该 Slot 的 admin 应答流（默认 {@code 2100 + slot}）。</p>
 *
 * <p>连接惰性建立：账户服务/Aeron driver 未启动时 admin 仍可提供用户、交易对等接口，
 * 只有充值调用会返回 503。</p>
 */
@Component
public class AeronAccountRpcPort implements AccountRpcPort, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(AeronAccountRpcPort.class);

    private final boolean enabled;
    private final Path aeronDir;
    private final String aeronChannel;
    private final int slotCount;
    private final int walStream;
    private final int responseStreamBase;
    private final long timeoutMillis;

    private final Object connectionLock = new Object();
    private volatile Connection connection;

    public AeronAccountRpcPort(
            @Value("${exchange.admin.account-rpc.enabled:true}") boolean enabled,
            @Value("${exchange.admin.account-rpc.aeron-dir:./data/aeron}") String aeronDir,
            @Value("${exchange.admin.account-rpc.channel:aeron:ipc}") String channel,
            @Value("${exchange.admin.account-rpc.slot-count:2}") int slotCount,
            @Value("${exchange.admin.account-rpc.wal-stream:3101}") int walStream,
            @Value("${exchange.admin.account-rpc.response-stream-base:2100}") int responseStreamBase,
            @Value("${exchange.admin.account-rpc.timeout-ms:1500}") long timeoutMillis) {
        if (slotCount < 1) {
            throw new IllegalArgumentException("account-rpc.slot-count must be >= 1: " + slotCount);
        }
        if (walStream <= 0 || responseStreamBase <= 0) {
            throw new IllegalArgumentException("account-rpc stream bases must be positive");
        }
        this.enabled = enabled;
        this.aeronDir = Path.of(aeronDir);
        this.aeronChannel = channel;
        this.slotCount = slotCount;
        this.walStream = walStream;
        this.responseStreamBase = responseStreamBase;
        this.timeoutMillis = timeoutMillis;
    }

    @Override
    public DepositAck deposit(long userId, int accountId, long amount) {
        if (!enabled) {
            throw new AccountRpcUnavailableException(
                    "充值通道已关闭（exchange.admin.account-rpc.enabled=false）");
        }
        int slot = SlotRouter.accountSlot(userId, slotCount);
        Connection active = connection();
        long correlationId = active.nextCorrelation();
        CompletableFuture<AccountCommandCodec.DepositAck> future = new CompletableFuture<>();
        active.pending.put(correlationId, future);
        try {
            byte[] deposit = AccountCommandCodec.encodeDeposit(
                    correlationId, userId, accountId, amount);
            if (!active.offer(AccountCommandBatchCodec.encode(List.of(deposit)), timeoutMillis)) {
                active.pending.remove(correlationId);
                discard();
                throw new AccountRpcUnavailableException(
                        "账户服务不可用：充值请求发送失败（slot=" + slot + "）");
            }
            AccountCommandCodec.DepositAck ack = future.get(timeoutMillis, TimeUnit.MILLISECONDS);
            return new DepositAck(ack.result(), ack.accountId(), ack.available());
        } catch (TimeoutException e) {
            active.pending.remove(correlationId);
            throw new AccountRpcUnavailableException("账户服务响应超时（slot=" + slot + "）", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            active.pending.remove(correlationId);
            throw new AccountRpcUnavailableException("充值请求被中断", e);
        } catch (ExecutionException e) {
            active.pending.remove(correlationId);
            throw new AccountRpcUnavailableException("账户服务调用失败：" + e.getCause(), e);
        }
    }

    /** 用户所属 Account Slot（配置必须与账户服务一致）。 */
    public int slotOf(long userId) {
        return SlotRouter.accountSlot(userId, slotCount);
    }

    public int slotCount() {
        return slotCount;
    }

    private Connection connection() {
        Connection active = connection;
        if (active != null) {
            return active;
        }
        synchronized (connectionLock) {
            if (connection == null) {
                connection = openConnection();
            }
            return connection;
        }
    }

    private Connection openConnection() {
        Aeron aeron = null;
        try {
            aeron = AeronSupport.connect(aeronDir);
            Publication publication = aeron.addPublication(aeronChannel, walStream);
            Subscription[] subscriptions = new Subscription[slotCount];
            for (int slot = 0; slot < slotCount; slot++) {
                subscriptions[slot] = aeron.addSubscription(aeronChannel, responseStreamBase + slot);
            }
            return Connection.start(aeron, publication, subscriptions);
        } catch (RuntimeException e) {
            if (aeron != null) {
                aeron.close();
            }
            throw new AccountRpcUnavailableException(
                    "无法连接账户服务（aeron.dir=" + aeronDir + "，请先启动 aeron driver / account 服务）", e);
        }
    }

    @Override
    @PreDestroy
    public void close() {
        discard();
    }

    private void discard() {
        synchronized (connectionLock) {
            if (connection != null) {
                try {
                    connection.close();
                } catch (RuntimeException e) {
                    LOG.warn("failed to close account rpc connection", e);
                }
                connection = null;
            }
        }
    }

    /** 一条 admin → Account 的异步通道：1 条 Account Settle WAL 发布 + 每个 Account Slot 一条回执订阅。 */
    private static final class Connection implements AutoCloseable {

        private final Aeron aeron;
        private final Publication publication;
        private final Subscription[] subscriptions;
        private final Map<Long, CompletableFuture<AccountCommandCodec.DepositAck>> pending =
                new ConcurrentHashMap<>();
        private final AtomicLong correlation =
                new AtomicLong(ThreadLocalRandom.current().nextLong(1L << 32, 1L << 62));
        private final Thread dispatcher;
        private volatile boolean running = true;

        private Connection(Aeron aeron, Publication publication, Subscription[] subscriptions) {
            this.aeron = aeron;
            this.publication = publication;
            this.subscriptions = subscriptions;
            this.dispatcher = new Thread(this::pollLoop, "admin-account-deposit-acks");
            this.dispatcher.setDaemon(true);
        }

        static Connection start(
                Aeron aeron, Publication publication, Subscription[] subscriptions) {
            Connection connection = new Connection(aeron, publication, subscriptions);
            connection.dispatcher.start();
            return connection;
        }

        long nextCorrelation() {
            return correlation.incrementAndGet();
        }

        boolean offer(byte[] payload, long timeoutMillis) {
            UnsafeBuffer buffer = new UnsafeBuffer(payload);
            long deadline = System.nanoTime() + Math.max(1L, timeoutMillis) * 1_000_000L;
            while (running) {
                long result = publication.offer(buffer, 0, payload.length);
                if (result >= 0L) {
                    return true;
                }
                if (result == Publication.CLOSED) {
                    return false;
                }
                if (System.nanoTime() > deadline) {
                    return false;
                }
                LockSupport.parkNanos(200L);
            }
            return false;
        }

        private void pollLoop() {
            IdleStrategy idle = AeronIdleStrategies.create();
            FragmentHandler handler = (buffer, offset, length, header) -> {
                if (length <= 0) {
                    return;
                }
                byte[] payload = new byte[length];
                buffer.getBytes(offset, payload);
                try {
                    AccountCommandCodec.DepositAck ack = AccountCommandCodec.decodeDepositAck(payload);
                    CompletableFuture<AccountCommandCodec.DepositAck> future =
                            pending.remove(ack.correlationId());
                    if (future != null) {
                        future.complete(ack);
                    }
                } catch (RuntimeException e) {
                    LOG.error("failed to decode account deposit ack", e);
                }
            };
            while (running) {
                int fragments = 0;
                for (Subscription subscription : subscriptions) {
                    fragments += subscription.poll(handler, 8);
                }
                idle.idle(fragments);
            }
        }

        @Override
        public void close() {
            running = false;
            try {
                dispatcher.join(2_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            for (CompletableFuture<AccountCommandCodec.DepositAck> future : pending.values()) {
                future.completeExceptionally(
                        new AccountRpcUnavailableException("充值通道已关闭"));
            }
            pending.clear();
            for (Subscription subscription : subscriptions) {
                try {
                    subscription.close();
                } catch (RuntimeException ignored) {
                    // best effort
                }
            }
            try {
                publication.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
            aeron.close();
        }
    }
}
