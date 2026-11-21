package com.me.currency.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.me.currency.dto.PlaceOrderRequest;
import com.me.currency.vo.CurrencyView;
import com.me.currency.vo.TradingPairView;
import com.me.shared.marketdata.LatestPriceQueryPort;
import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderType;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * 下单入口热路径：最小单位换算、最小下单量 / 金额校验、市价买入预算。
 */
class OrderCommandAssemblerTest {

    private static final String SYMBOL = "BTC-USDT";
    private static final long USER = 9_001L;
    private static final long PRICE = 5_000_000L;       // 50,000.00
    private static final long TWO_BTC = 200_000_000L;   // 2 BTC（基础币 raw 单位）
    private static final long MIN_QUANTITY = 1_000L;
    private static final long MIN_AMOUNT = 10_000L;
    private static final long LATEST_PRICE = 5_000_000L;

    private final OrderCommandAssembler assembler = assembler(
            pair(2, 8, MIN_QUANTITY, MIN_AMOUNT), LATEST_PRICE);

    @Test
    void limitBuyScalesQuantityAndCarriesScales() {
        OrderCommandAssembler.Result result = assembler.assemble(new PlaceOrderRequest(
                "req-1", USER, "btc-usdt", OrderSide.BUY, OrderType.LIMIT,
                PRICE, TWO_BTC, null));

        assertTrue(result.accepted());
        assertNotNull(result.orderId());
        assertNotNull(result.command());
        assertEquals(SYMBOL, result.command().symbol());
        assertEquals(TWO_BTC, result.command().quantity());
        assertEquals(PRICE, result.command().price());
        assertEquals(2, result.command().priceScale());
        assertEquals(8, result.command().baseRawScale());
        assertEquals(6, result.command().quoteRawScale());
        assertEquals(0L, result.command().amount());
    }

    @Test
    void marketBuyCarriesClientBudgetAsAmount() {
        long budget = 105_000_000_000L;
        OrderCommandAssembler.Result result = assembler.assemble(new PlaceOrderRequest(
                "req-2", USER, SYMBOL, OrderSide.BUY, OrderType.MARKET,
                null, TWO_BTC, budget));

        assertTrue(result.accepted());
        assertEquals(0L, result.command().price());
        assertEquals(budget, result.command().amount());
        assertEquals(TWO_BTC, result.command().quantity());
    }

    @Test
    void marketBuyWithoutBudgetIsRejected() {
        assertRejected(new PlaceOrderRequest(
                        "req-3", USER, SYMBOL, OrderSide.BUY, OrderType.MARKET,
                        null, TWO_BTC, null),
                "AMOUNT_REQUIRED_FOR_MARKET_BUY");
    }

    @Test
    void minOrderQuantityAndAmountAreEnforced() {
        assertRejected(new PlaceOrderRequest(
                        "req-4", USER, SYMBOL, OrderSide.BUY, OrderType.LIMIT,
                        PRICE, MIN_QUANTITY - 1, null),
                "BELOW_MIN_ORDER_QUANTITY");

        // 数量达到最小下单量，但 price × quantity = 1 × 1,000 / 10^4 = 0 < MIN_AMOUNT。
        assertRejected(new PlaceOrderRequest(
                        "req-5", USER, SYMBOL, OrderSide.BUY, OrderType.LIMIT,
                        1L, MIN_QUANTITY, null),
                "BELOW_MIN_ORDER_AMOUNT");
    }

    @Test
    void marketSellUsesLatestPriceForMinAmount() {
        OrderCommandAssembler.Result accepted = assembler.assemble(new PlaceOrderRequest(
                "req-6", USER, SYMBOL, OrderSide.SELL, OrderType.MARKET,
                null, TWO_BTC, null));
        assertTrue(accepted.accepted());

        // 参考价缺失时跳过最小金额校验（订单按 IOC 撤销）。
        OrderCommandAssembler.Result noReference = assembler(
                pair(2, 8, MIN_QUANTITY, MIN_AMOUNT), null)
                .assemble(new PlaceOrderRequest(
                        "req-7", USER, SYMBOL, OrderSide.SELL, OrderType.MARKET,
                        null, TWO_BTC, null));
        assertTrue(noReference.accepted());
    }

    private void assertRejected(PlaceOrderRequest request, String expectedReason) {
        OrderCommandAssembler.Result result = assembler.assemble(request);
        assertFalse(result.accepted());
        assertEquals(expectedReason, result.reason());
        assertNull(result.command());
        assertNull(result.orderId());
    }

    private static OrderCommandAssembler assembler(TradingPairView pair, Long latestPrice) {
        PairService pairService = mock(PairService.class);
        CurrencyService currencyService = mock(CurrencyService.class);
        when(pairService.listPairs()).thenReturn(List.of(pair));
        when(pairService.listOnlinePairs()).thenReturn(List.of(pair));
        when(currencyService.listEnabledCurrencies()).thenReturn(List.of(
                new CurrencyView(1L, "BTC", "Bitcoin", 8, 8, 1, 1),
                new CurrencyView(3L, "USDT", "Tether", 2, 6, 1, 2)));

        CurrencyConfigCache cache = new CurrencyConfigCache(pairService, currencyService);
        cache.load();
        LatestPriceQueryPort latest = symbol -> latestPrice;
        return new OrderCommandAssembler(cache, new OrderIdGenerator(), latest);
    }

    private static TradingPairView pair(int priceScale, int quantityScale,
                                        long minQuantity, long minAmount) {
        return new TradingPairView(1L, SYMBOL, "BTC", "USDT",
                priceScale, quantityScale, minQuantity, minAmount, 0, 0, 1, 1);
    }
}
