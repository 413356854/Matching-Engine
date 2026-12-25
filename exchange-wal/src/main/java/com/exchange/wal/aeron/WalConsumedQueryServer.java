package com.exchange.wal.aeron;

import com.exchange.common.api.WalConsumedQueryResult;
import com.exchange.common.rpc.WalConsumedQueryCodec;
import com.exchange.transport.aeron.AeronIdleStrategies;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * WAL 重启申请/重启完成的 Aeron 控制服务（沿用原 consumed 查询协议与响应结构）。
 *
 * <p>独立控制线程接收 {@code model+slot} 请求：重启申请调用
 * {@link WalService#requestRestart}，关闭上游消费闸门并返回稳定 consumed 快照；重启完成
 * 调用 {@link WalService#completeRestart}，按模型 Slot 消除重启待办，全部完成后重新开放
 * 消费。控制线程不进入 WAL consumer、Slot writer、settle ack 或下游分发线程，不读取
 * WAL 文件，使用与 WAL 输入/分发队列及 Order 查询独立的请求/应答 Stream 对。</p>
 */
public final class WalConsumedQueryServer implements AutoCloseable {

    /** 该服务实例处理的控制动作。 */
    public enum Operation {
        REQUEST_RESTART,
        COMPLETE_RESTART
    }

    /** 默认重启完成请求流（重启申请沿用原 1510/1511 查询流）。 */
    public static final int DEFAULT_RESTART_COMPLETE_QUERY_STREAM = 1_512;
    /** 默认重启完成应答流。 */
    public static final int DEFAULT_RESTART_COMPLETE_REPLY_STREAM = 1_513;

    private static final Logger LOG =
            System.getLogger(WalConsumedQueryServer.class.getName());
    private static final long REPLY_OFFER_TIMEOUT_NANOS = 1_000_000_000L;

    private final Subscription subscription;
    private final Publication publication;
    private final WalService walService;
    private final Operation operation;
    private final Thread worker;
    private UnsafeBuffer sendBuffer = new UnsafeBuffer(new byte[512]);
    private volatile boolean running = true;

    private WalConsumedQueryServer(
            Subscription subscription,
            Publication publication,
            WalService walService,
            Operation operation) {
        this.subscription = subscription;
        this.publication = publication;
        this.walService = walService;
        this.operation = operation;
        this.worker = new Thread(this::run,
                operation == Operation.REQUEST_RESTART
                        ? "wal-restart-apply"
                        : "wal-restart-complete");
        this.worker.setDaemon(true);
    }

    /** 启动重启申请服务（原 consumed 查询 Stream 对，调用方无需更换参数/响应协议）。 */
    public static WalConsumedQueryServer start(
            Aeron aeron,
            String channel,
            int queryStream,
            int replyStream,
            WalService walService) {
        return start(aeron, channel, queryStream, replyStream,
                walService, Operation.REQUEST_RESTART);
    }

    /** 启动重启完成服务；建议使用 {@link #DEFAULT_RESTART_COMPLETE_QUERY_STREAM} 对流。 */
    public static WalConsumedQueryServer startForRestartCompletion(
            Aeron aeron,
            String channel,
            int queryStream,
            int replyStream,
            WalService walService) {
        return start(aeron, channel, queryStream, replyStream,
                walService, Operation.COMPLETE_RESTART);
    }

    /** 指定控制动作启动服务。 */
    public static WalConsumedQueryServer start(
            Aeron aeron,
            String channel,
            int queryStream,
            int replyStream,
            WalService walService,
            Operation operation) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (channel == null || channel.isBlank()) {
            throw new IllegalArgumentException("channel must not be blank");
        }
        if (queryStream <= 0 || replyStream <= 0) {
            throw new IllegalArgumentException("query/reply stream ids must be > 0");
        }
        if (queryStream == replyStream) {
            throw new IllegalArgumentException("query and reply streams must be different");
        }
        if (walService == null) {
            throw new IllegalArgumentException("walService must not be null");
        }
        if (operation == null) {
            throw new IllegalArgumentException("operation must not be null");
        }
        Subscription subscription = aeron.addSubscription(channel, queryStream);
        Publication publication = null;
        try {
            publication = aeron.addPublication(channel, replyStream);
            WalConsumedQueryServer server =
                    new WalConsumedQueryServer(
                            subscription, publication, walService, operation);
            server.worker.start();
            return server;
        } catch (RuntimeException e) {
            if (publication != null) {
                publication.close();
            }
            subscription.close();
            throw e;
        }
    }

    private void run() {
        IdleStrategy idle = AeronIdleStrategies.create();
        FragmentHandler handler = (buffer, offset, length, header) -> {
            if (length <= 0 || !running) {
                return;
            }
            byte[] payload = new byte[length];
            buffer.getBytes(offset, payload);
            try {
                handle(payload);
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "failed to handle WAL restart control request", e);
            }
        };
        FragmentAssembler assembler = new FragmentAssembler(handler);
        while (running) {
            int fragments = subscription.poll(assembler, 64);
            idle.idle(fragments);
        }
    }

    private void handle(byte[] payload) {
        WalConsumedQueryCodec.Request request =
                WalConsumedQueryCodec.decodeRequest(payload);
        WalConsumedQueryResult result = switch (operation) {
            case REQUEST_RESTART -> walService.requestRestart(
                    request.query().model(), request.query().slot());
            case COMPLETE_RESTART -> walService.completeRestart(
                    request.query().model(), request.query().slot());
        };
        byte[] response =
                WalConsumedQueryCodec.encodeResponse(request.correlationId(), result);
        if (!offer(response)) {
            LOG.log(Level.WARNING,
                    "failed to offer WAL restart control response: correlationId={0}",
                    Long.toString(request.correlationId()));
        }
    }

    private boolean offer(byte[] payload) {
        if (payload.length > sendBuffer.capacity()) {
            sendBuffer = new UnsafeBuffer(new byte[payload.length]);
        }
        sendBuffer.putBytes(0, payload, 0, payload.length);
        long deadline = System.nanoTime() + REPLY_OFFER_TIMEOUT_NANOS;
        while (running) {
            long result = publication.offer(sendBuffer, 0, payload.length);
            if (result >= 0L) {
                return true;
            }
            if (result == Publication.CLOSED) {
                return false;
            }
            if (System.nanoTime() > deadline) {
                return false;
            }
            LockSupport.parkNanos(100_000L);
        }
        return false;
    }

    @Override
    public void close() {
        running = false;
        try {
            worker.join(2_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        try {
            subscription.close();
        } catch (RuntimeException ignored) {
            // best effort
        }
        try {
            publication.close();
        } catch (RuntimeException ignored) {
            // best effort
        }
    }
}
