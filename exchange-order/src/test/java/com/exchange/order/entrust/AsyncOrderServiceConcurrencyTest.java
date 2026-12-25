package com.exchange.order.entrust;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import com.exchange.order.entrust.impl.OrderServiceImpl;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** 验证 insert/update 两条线程并发调用 OrderService 时，各自处理的订单互不丢失。 */
class AsyncOrderServiceConcurrencyTest {

    private static final int SYMBOL = 1;

    private record FreezeCmd(long userId, long orderId, long freezeId) {
    }

    private static final class ThreadSafeAccountPort implements AsyncAccountPort {
        final ConcurrentLinkedQueue<FreezeCmd> freezes = new ConcurrentLinkedQueue<>();

        @Override
        public void freeze(
                long userId, long orderId, long freezeId,
                int symbolId, int accountId, long amount) {
            freezes.add(new FreezeCmd(userId, orderId, freezeId));
        }

        @Override
        public void release(long userId, long orderId, int accountId, long amount) {
        }

        @Override
        public void settleFill(
                long userId, long tradeId, long orderId,
                int debitAccountId, long debitAmount, int creditAccountId, long creditAmount) {
        }
    }

    private static final class ThreadSafeResultSink implements OrderResultSink {
        final Map<Long, OrderResult> byCorrelation = new ConcurrentHashMap<>();

        @Override
        public void onOrderResult(long correlationId, OrderResult result) {
            byCorrelation.put(correlationId, result);
        }
    }

    private static OrderRequest sell(long orderId, long userId) {
        return new OrderRequest(
                orderId, userId, SYMBOL, Side.SELL.code(), (byte) 0,
                1_000L, 1L, "c-" + orderId, 1L);
    }

    @Test
    void newOrderSubmitRacingFreezeAckForDistinctOrdersLosesNothing() throws Exception {
        ThreadSafeAccountPort account = new ThreadSafeAccountPort();
        ThreadSafeResultSink sink = new ThreadSafeResultSink();
        OrderService service = new OrderServiceImpl(
                account, sink,
                Map.of(SYMBOL, new OrderService.EngineSpec(4_096, 4_096, 0, 1)),
                HistorySink.NOOP);
        ExecutorService lanes = Executors.newFixedThreadPool(2, runnable -> {
            Thread thread = new Thread(runnable, "parallel-order-test-lane");
            thread.setDaemon(true);
            return thread;
        });
        try {
            for (long pair = 0L; pair < 100L; pair++) {
                long ackId = pair * 2L + 1L;
                long newId = ackId + 1L;
                OrderRequest ackRequest = sell(ackId, 1_000L + ackId);
                OrderRequest newRequest = sell(newId, 1_000L + newId);
                service.submitAsync(ackRequest, ackId);
                CyclicBarrier start = new CyclicBarrier(2);
                Future<?> ack = lanes.submit(() -> {
                    await(start);
                    service.onFreezeAck(
                            ackId, ackId, ackRequest.userId(), SYMBOL, AsyncAccountPort.OK);
                });
                Future<?> insert = lanes.submit(() -> {
                    await(start);
                    service.submitAsync(newRequest, newId);
                });
                ack.get(5L, TimeUnit.SECONDS);
                insert.get(5L, TimeUnit.SECONDS);

                assertThat(sink.byCorrelation.get(ackId))
                        .isNotNull()
                        .matches(result -> result.accepted()
                                && result.status() == OrderStatus.NEW.code());
                // 新单只发起冻结，尚未收到 ACK，不能产生最终结果。
                assertThat(sink.byCorrelation).doesNotContainKey(newId);

                service.onFreezeAck(
                        newId, newId, newRequest.userId(), SYMBOL, AsyncAccountPort.OK);
                assertThat(sink.byCorrelation.get(newId))
                        .isNotNull()
                        .matches(result -> result.accepted()
                                && result.status() == OrderStatus.NEW.code());
            }
            assertThat(account.freezes).hasSize(200);
            assertThat(account.freezes)
                    .extracting(FreezeCmd::orderId)
                    .doesNotHaveDuplicates();
            assertThat(service.pendingFreezeCount()).isZero();
        } finally {
            lanes.shutdownNow();
            service.close();
        }
    }

    @Test
    void concurrentNewOrderSubmitsEachIssueOwnFreeze() throws Exception {
        ThreadSafeAccountPort account = new ThreadSafeAccountPort();
        ThreadSafeResultSink sink = new ThreadSafeResultSink();
        OrderService service = new OrderServiceImpl(
                account, sink,
                Map.of(SYMBOL, new OrderService.EngineSpec(4_096, 4_096, 0, 1)),
                HistorySink.NOOP);
        ExecutorService inserts = Executors.newFixedThreadPool(8);
        try {
            List<Future<?>> submitted = new java.util.ArrayList<>();
            for (long orderId = 1L; orderId <= 64L; orderId++) {
                long id = orderId;
                OrderRequest request = sell(id, 1_000L + id);
                submitted.add(inserts.submit(() -> service.submitAsync(request, id)));
            }
            for (Future<?> future : submitted) {
                future.get(5L, TimeUnit.SECONDS);
            }
            assertThat(account.freezes).hasSize(64);
            assertThat(account.freezes)
                    .extracting(FreezeCmd::orderId)
                    .doesNotHaveDuplicates();
            assertThat(service.pendingFreezeCount()).isEqualTo(64);
            assertThat(sink.byCorrelation).isEmpty();

            for (long orderId = 1L; orderId <= 64L; orderId++) {
                service.onFreezeAck(orderId, orderId, 1_000L + orderId, SYMBOL, AsyncAccountPort.OK);
            }
            assertThat(sink.byCorrelation).hasSize(64);
            for (long orderId = 1L; orderId <= 64L; orderId++) {
                OrderResult accepted = sink.byCorrelation.get(orderId);
                assertThat(accepted.accepted()).isTrue();
                assertThat(accepted.status()).isEqualTo(OrderStatus.NEW.code());
            }
            assertThat(service.pendingFreezeCount()).isZero();
        } finally {
            inserts.shutdownNow();
            service.close();
        }
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await(5L, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("parallel test lane could not reach barrier", e);
        }
    }
}
