package com.exchange.order.entrust;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderSummary;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import com.exchange.order.entrust.impl.OrderServiceImpl;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** 当前委托查询：userId/symbolId 索引、状态过滤、分页与终态移除。 */
class OrderServiceQueryTest {

    private static final int SYMBOL_A = 1;
    private static final int SYMBOL_B = 2;

    private static final class NoopAsyncAccount implements AsyncAccountPort {
        @Override
        public void freeze(
                long userId, long orderId, long freezeId, int symbolId, int accountId, long amount) {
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

    private final Map<Long, Object> results = new HashMap<>();
    private final OrderService service = new OrderServiceImpl(
            new NoopAsyncAccount(),
            (correlationId, result) -> results.put(correlationId, result),
            Map.of(
                    SYMBOL_A, new OrderService.EngineSpec(1_024, 1_024, 0, 1),
                    SYMBOL_B, new OrderService.EngineSpec(1_024, 1_024, 0, 1)),
            HistorySink.NOOP);
    private long nextCorrelation = 1_000L;

    private OrderRequest request(
            long orderId, long userId, int symbolId, Side side, long price, long quantity) {
        return new OrderRequest(
                orderId, userId, symbolId, side.code(), (byte) 0,
                price, quantity, "c-" + orderId, 1L);
    }

    private void submitAndAck(OrderRequest request) {
        long correlationId = ++nextCorrelation;
        service.submitAsync(request, correlationId);
        service.onFreezeAck(
                request.orderId(), request.orderId(), request.userId(),
                request.symbolId(), AsyncAccountPort.OK);
    }

    @Test
    void indexesByUserAndSymbolAndPaginatesByOrderIdDesc() {
        submitAndAck(request(1L, 10L, SYMBOL_A, Side.BUY, 100L, 10L));
        submitAndAck(request(2L, 20L, SYMBOL_A, Side.SELL, 101L, 5L));
        submitAndAck(request(3L, 10L, SYMBOL_B, Side.BUY, 200L, 1L));

        assertThat(ids(service.queryUserOrders(10L, 0, 0, 0, 20))).containsExactly(3L, 1L);
        assertThat(ids(service.queryAdminOrders(SYMBOL_A, 0L, 0, 0, 20))).containsExactly(2L, 1L);
        assertThat(ids(service.queryUserOrders(10L, SYMBOL_A, 0, 0, 20))).containsExactly(1L);
        assertThat(ids(service.queryAdminOrders(0, 0L, 0, 0, 20))).containsExactly(3L, 2L, 1L);

        OrderQueryResult page = service.queryAdminOrders(SYMBOL_A, 0L, 0, 1, 1);
        assertThat(page.total()).isEqualTo(2);
        assertThat(ids(page)).containsExactly(1L);

        OrderQueryResult filtered = service.queryAdminOrders(
                0, 0L, 1 << OrderStatus.NEW.code(), 0, 20);
        assertThat(ids(filtered)).containsExactly(3L, 2L, 1L);
        assertThat(service.queryAdminOrders(0, 0L, 1 << OrderStatus.FILLED.code(), 0, 20).total())
                .isZero();
    }

    @Test
    void intersectsUserAndSymbolFiltersRegardlessOfIndexSetSize() {
        // 用户 10 的委托横跨两个交易对（ordersByUser 集合更大）。
        submitAndAck(request(1L, 10L, SYMBOL_A, Side.BUY, 100L, 10L));
        submitAndAck(request(2L, 20L, SYMBOL_A, Side.SELL, 101L, 5L));
        submitAndAck(request(3L, 10L, SYMBOL_B, Side.BUY, 200L, 1L));
        submitAndAck(request(4L, 30L, SYMBOL_B, Side.SELL, 201L, 1L));
        // 交易对 A 的委托来自多个用户且数量更多（ordersBySymbol 集合更大）。
        submitAndAck(request(5L, 40L, SYMBOL_A, Side.BUY, 90L, 1L));
        submitAndAck(request(6L, 50L, SYMBOL_A, Side.SELL, 110L, 1L));

        // 两个索引集合都包含目标结果，取较小集合并应用另一条件后仍只返回交集。
        OrderQueryResult userInSymbol = service.queryUserOrders(10L, SYMBOL_A, 0, 0, 20);
        assertThat(ids(userInSymbol)).containsExactly(1L);
        assertThat(userInSymbol.total()).isEqualTo(1);

        OrderQueryResult symbolOnly = service.queryAdminOrders(SYMBOL_A, 0L, 0, 0, 20);
        assertThat(ids(symbolOnly)).containsExactly(6L, 5L, 2L, 1L);

        // 候选集合中没有任何交集时返回空，不泄漏其他用户/交易对委托。
        assertThat(service.queryAdminOrders(SYMBOL_B, 40L, 0, 0, 20).total()).isZero();
        // 前端用户查询严格要求 userId > 0，不能按交易对查询全市场委托。
        assertThat(service.queryUserOrders(0L, SYMBOL_A, 0, 0, 20).total()).isZero();

        // offset 超过总数时只返回 total，不再排序输出。
        OrderQueryResult beyond = service.queryAdminOrders(SYMBOL_A, 0L, 0, 10, 20);
        assertThat(beyond.orders()).isEmpty();
        assertThat(beyond.total()).isEqualTo(4);
    }

    @Test
    void indexFollowsLifecycleAndRemovesEveryTerminalStatus() {
        OrderRequest pending = request(1L, 10L, SYMBOL_A, Side.BUY, 100L, 10L);
        service.submitAsync(pending, ++nextCorrelation);
        OrderSummary freezePending = service.queryUserOrders(10L, 0, 0, 0, 20).orders().get(0);
        assertThat(freezePending.status()).isEqualTo(OrderStatus.FREEZE_PENDING.code());

        service.onFreezeAck(1L, 1L, 10L, SYMBOL_A, AsyncAccountPort.OK);
        assertThat(service.queryUserOrders(10L, 0, 0, 0, 20).orders().get(0).status())
                .isEqualTo(OrderStatus.NEW.code());

        // 卖单 2 与买单 1 按 100 成交 4：卖单完全成交移除，买单部分成交保留。
        submitAndAck(request(2L, 20L, SYMBOL_A, Side.SELL, 100L, 4L));
        OrderQueryResult afterTrade = service.queryAdminOrders(SYMBOL_A, 0L, 0, 0, 20);
        assertThat(ids(afterTrade)).containsExactly(1L);
        OrderSummary partial = afterTrade.orders().get(0);
        assertThat(partial.status()).isEqualTo(OrderStatus.PARTIALLY_FILLED.code());
        assertThat(partial.filledQuantity()).isEqualTo(4L);
        assertThat(partial.remainingQuantity()).isEqualTo(6L);
        assertThat(service.queryUserOrders(20L, 0, 0, 0, 20).total()).isZero();

        // 撤单（CANCELED）后从索引与 orders 移除。
        service.cancelAsync(1L, 10L, SYMBOL_A, ++nextCorrelation);
        assertThat(service.queryAdminOrders(0, 0L, 0, 0, 20).total()).isZero();

        // 冻结失败（REJECTED）同样不留在索引。
        OrderRequest rejected = request(3L, 30L, SYMBOL_B, Side.BUY, 100L, 1L);
        service.submitAsync(rejected, ++nextCorrelation);
        service.onFreezeAck(3L, 3L, 30L, SYMBOL_B, AsyncAccountPort.INSUFFICIENT_FUNDS);
        assertThat(service.queryUserOrders(30L, 0, 0, 0, 20).total()).isZero();
        assertThat(service.queryAdminOrders(SYMBOL_B, 0L, 0, 0, 20).total()).isZero();

        // 其他用户的存活委托不受影响。
        submitAndAck(request(4L, 40L, SYMBOL_B, Side.SELL, 200L, 1L));
        assertThat(ids(service.queryUserOrders(40L, 0, 0, 0, 20))).containsExactly(4L);
    }

    private static List<Long> ids(OrderQueryResult result) {
        List<Long> ids = new ArrayList<>();
        for (OrderSummary order : result.orders()) {
            ids.add(order.orderId());
        }
        return ids;
    }
}
