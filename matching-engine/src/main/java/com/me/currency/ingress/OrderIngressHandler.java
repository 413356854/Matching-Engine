package com.me.currency.ingress;

import com.lmax.disruptor.EventHandler;
import com.me.shared.order.OrderCommand;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 下单 Disruptor 的唯一聚合线程：把订单按 symbol 攒进 {@code Map<String, List>}。
 *
 * <p>flush 触发条件（任一满足即把 map 中<b>所有 symbol</b> 的订单打包发送）：
 * <ul>
 *   <li>任一 symbol 的待发送列表达到 {@code app.currency.ingress.batch-size}
 *       （默认 2000）；</li>
 *   <li>收到定时 tick（默认每 20ms）且 map 非空。</li>
 * </ul>
 *
 * <p>一次 flush 按 symbol 分组，每个 symbol 一条 {@code OrderCommandBatch}（{@code key=symbol}）。
 * 同一 symbol 的订单顺序在批次内保持不变，批次之间也按本线程的发送顺序进入同一分区，
 * 因此价格-时间优先依赖的下单顺序不变。
 *
 * <p>本线程只做内存聚合和 Kafka {@code send} 入队，不等待 broker ack；同一 symbol 的
 * 同步入队失败会按配置做有界重试，重试耗尽后把整批命令记录为 {@code REJECTED} 终态，
 * 然后继续处理下一组，保证单组故障不会阻塞或丢失后续 symbol 的批次。
 */
final class OrderIngressHandler implements EventHandler<OrderIngressEvent> {

    private static final Logger log = LoggerFactory.getLogger(OrderIngressHandler.class);

    private final int batchSize;
    private final int sendRetries;
    private final long sendRetryBackoffMs;
    private final OrderBatchSender sender;
    private final OrderRejectionRecorder rejectionRecorder;
    private final boolean publishEnabled;
    private final Map<String, List<OrderCommand>> pendingBySymbol = new LinkedHashMap<>();

    OrderIngressHandler(OrderIngressProperties properties, OrderBatchSender sender,
                        OrderRejectionRecorder rejectionRecorder) {
        this.batchSize = properties.batchSize();
        this.sendRetries = properties.sendRetries();
        this.sendRetryBackoffMs = properties.sendRetryBackoffMs();
        this.sender = sender;
        this.rejectionRecorder = rejectionRecorder;
        this.publishEnabled = properties.publishEnabled();
    }

    @Override
    public void onEvent(OrderIngressEvent event, long sequence, boolean endOfBatch) {
        CompletableFuture<Void> stop = event.stop();
        if (stop != null) {
            event.clear();
            flush();
            stop.complete(null);
            return;
        }
        if (event.tick()) {
            event.clear();
            flush();
            return;
        }
        OrderCommand command = event.command();
        event.clear();
        if (command == null) {
            return;
        }
        List<OrderCommand> orders = pendingBySymbol.computeIfAbsent(
                command.symbol(), ignored -> new ArrayList<>());
        orders.add(command);
        if (orders.size() >= batchSize) {
            flush();
        }
    }

    /** ring 停止后由 stop 线程调用，发完剩余命令。 */
    void flushRemaining() {
        flush();
    }

    /** 把当前 map 中所有 symbol 的订单按 symbol 分组发送，并清空 map。 */
    void flush() {
        if (pendingBySymbol.isEmpty()) {
            return;
        }
        Map<String, List<OrderCommand>> batch = new LinkedHashMap<>(pendingBySymbol);
        pendingBySymbol.clear();
        if (!publishEnabled) {
            return;
        }

        for (Map.Entry<String, List<OrderCommand>> entry : batch.entrySet()) {
            sendWithRetry(entry.getKey(), entry.getValue());
        }
    }

    /**
     * 同步入队失败后按配置做有界重试；重试耗尽后记录 {@code REJECTED} 终态。
     *
     * <p>{@code KafkaProducer.send} 同步抛出时记录尚未进入 producer 缓冲区（缓冲区满 /
     * 等元数据超时 / producer 关闭等），因此重试不会产生重复命令。异步 broker ack 失败
     * 走 publisher 的回调，不在本方法的处理范围内。
     */
    private void sendWithRetry(String symbol, List<OrderCommand> commands) {
        int maxAttempts = sendRetries + 1;
        int attempts = 0;
        RuntimeException failure = null;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            attempts = attempt;
            try {
                sender.send(symbol, commands);
                return;
            } catch (RuntimeException e) {
                failure = e;
                if (attempt < maxAttempts) {
                    log.error("order command batch send failed, retrying: symbol={}, size={}, "
                                    + "attempt={}/{}",
                            symbol, commands.size(), attempt, maxAttempts, e);
                    if (!pauseBeforeRetry()) {
                        break;
                    }
                }
            }
        }
        log.error("order command batch send failed after {} attempt(s), recording REJECTED: "
                        + "symbol={}, size={}",
                attempts, symbol, commands.size(), failure);
        recordRejected(symbol, commands);
    }

    /** @return false 表示线程被中断，调用方应停止重试。 */
    private boolean pauseBeforeRetry() {
        if (sendRetryBackoffMs <= 0) {
            return true;
        }
        try {
            Thread.sleep(sendRetryBackoffMs);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private void recordRejected(String symbol, List<OrderCommand> commands) {
        try {
            rejectionRecorder.recordRejected(symbol, commands);
        } catch (RuntimeException e) {
            log.error("failed to record rejected order history: symbol={}, size={}",
                    symbol, commands.size(), e);
        }
    }
}
