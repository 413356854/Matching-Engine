package com.me.currency.mq;

import com.me.currency.repository.OrderAbnormalRepository;
import com.me.shared.order.OrderCommand;
import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 下单 Kafka 异步失败命令的留存实现：producer 回调只做入队，由单线程批量写入 QuestDB
 * {@code ord_abnormal}。
 *
 * <p>回调运行在 Kafka producer 的网络线程上，不能直接做同步 JDBC 写入；这里用有界队列
 * + 单写线程隔离。队列满时丢弃并记日志——异常订单只要求“尽力留存”，不能反过来阻塞
 * producer。
 *
 * <p>不做去重：回调失败无法判断记录是否已写入 broker，重复回调允许重复行。
 */
@Component
public class OrderAbnormalRecorder {

    private static final Logger log = LoggerFactory.getLogger(OrderAbnormalRecorder.class);

    /** 待写批次上限；每批最多一个 symbol 的聚合批次（默认 2000 条）。 */
    static final int QUEUE_CAPACITY = 64;

    private static final String WRITER_THREAD_NAME = "order-abnormal-writer";

    private final OrderAbnormalRepository repository;
    private final ThreadPoolExecutor executor;

    public OrderAbnormalRecorder(OrderAbnormalRepository repository) {
        this.repository = repository;
        RejectedExecutionHandler discard = (task, pool) ->
                log.error("order abnormal queue is full, dropping failed batch");
        this.executor = new ThreadPoolExecutor(
                1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(QUEUE_CAPACITY),
                runnable -> {
                    Thread thread = new Thread(runnable, WRITER_THREAD_NAME);
                    thread.setDaemon(true);
                    return thread;
                },
                discard);
    }

    /**
     * 留存一批异步投递失败的命令；在 producer 回调线程上调用，只做非阻塞入队。
     */
    public void recordFailedBatch(String symbol, List<OrderCommand> commands, String error) {
        if (commands == null || commands.isEmpty()) {
            return;
        }
        try {
            List<OrderCommand> snapshot = List.copyOf(commands);
            Instant failedAt = Instant.now();
            executor.execute(() -> write(symbol, snapshot, error, failedAt));
        } catch (RuntimeException e) {
            log.error("failed to enqueue abnormal orders: symbol={}, size={}",
                    symbol, commands.size(), e);
        }
    }

    private void write(String symbol, List<OrderCommand> commands, String error,
                       Instant failedAt) {
        try {
            repository.insertBatch(commands, error, failedAt);
        } catch (RuntimeException e) {
            log.error("failed to archive abnormal orders: symbol={}, size={}",
                    symbol, commands.size(), e);
        }
    }

    /** 停机时尽量写完队列中的批次；写不完的由 daemon 线程随进程退出。 */
    @PreDestroy
    void shutdown() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
    }
}
