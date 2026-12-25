package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HistoryTradeQueryServiceTest {

    private static final QuestDbConfig CONFIG = new QuestDbConfig(
            "127.0.0.1", 19000, 18812, 19009,
            "admin", "quest", "qdb_matching_flash",
            true, 1_024, 1, 50, 1_000, 200,
            Map.of(1, "BTCUSDT", 2, "ETHUSDT"),
            Map.of(0, "BTC", 1, "USDT"), false);

    @Test
    void userQueryJoinsOrderHistoryAndComputesRoleAndUserSide() {
        HistoryTradeQuery query = new HistoryTradeQuery(
                HistoryTradeQuery.Scope.USER,
                101L,
                800001L,
                700003L,
                "btc/usdt",
                1_700_000_000_000_000L,
                1_700_000_001_000_000L,
                1,
                20);
        String symbol = HistoryOrderQueryService.resolveStoredSymbol(CONFIG, query.symbol());
        assertThat(symbol).isEqualTo("BTCUSDT");

        String from = HistoryTradeQueryService.buildFrom(query);
        String where = HistoryTradeQueryService.buildWhere(query, symbol);
        String countSql = HistoryTradeQueryService.buildCountSql(query, symbol);
        String pageSql = HistoryTradeQueryService.buildPageSql(query, symbol, 20L, 40L);

        assertThat(from).isEqualTo(
                " from mf_trade t"
                        + " left join order_history taker_oh on t.taker_order_id = taker_oh.order_id"
                        + " left join order_history maker_oh on t.maker_order_id = maker_oh.order_id");
        assertThat(where).isEqualTo(
                " where (taker_oh.user_id = 101 or maker_oh.user_id = 101)"
                        + " and t.trade_id = 800001"
                        + " and (t.taker_order_id = 700003 or t.maker_order_id = 700003)"
                        + " and t.symbol = 'BTCUSDT'"
                        + " and t.executed_at >= cast(1700000000000000 as timestamp)"
                        + " and t.executed_at <= cast(1700000001000000 as timestamp)");
        assertThat(countSql).isEqualTo("select count()" + from + where);
        assertThat(pageSql).startsWith(
                "select t.trade_id, t.symbol, t.taker_side, t.price, t.quantity, t.amount,"
                        + " t.taker_order_id, t.maker_order_id,"
                        + " cast(t.executed_at as long) as executed_at_micros,"
                        + " case when taker_oh.user_id = 101 then 'TAKER' else 'MAKER' end as user_role,"
                        + " case when taker_oh.user_id = 101 then taker_oh.side else maker_oh.side end as user_side,"
                        + " case when taker_oh.user_id = 101 then t.taker_order_id else t.maker_order_id end as user_order_id");
        assertThat(pageSql).endsWith(
                from + where + " order by t.executed_at desc, t.trade_id desc limit 20, 40");
    }

    @Test
    void adminQueryWithoutUserReadsMfTradeDirectly() {
        HistoryTradeQuery query = new HistoryTradeQuery(
                HistoryTradeQuery.Scope.ADMIN,
                0L, null, null, null, null, null, 0, 20);

        assertThat(HistoryTradeQueryService.buildFrom(query))
                .isEqualTo(" from mf_trade t");
        assertThat(HistoryTradeQueryService.buildWhere(query, null)).isEmpty();
        assertThat(HistoryTradeQueryService.buildCountSql(query, null))
                .isEqualTo("select count() from mf_trade t");
        assertThat(HistoryTradeQueryService.buildPageSql(query, null, 0L, 20L))
                .isEqualTo("select t.trade_id, t.symbol, t.taker_side, t.price, t.quantity,"
                        + " t.amount, t.taker_order_id, t.maker_order_id,"
                        + " cast(t.executed_at as long) as executed_at_micros"
                        + " from mf_trade t"
                        + " order by t.executed_at desc, t.trade_id desc limit 0, 20");
    }

    @Test
    void adminQueryWithUserFiltersTakerOrMaker() {
        HistoryTradeQuery query = new HistoryTradeQuery(
                HistoryTradeQuery.Scope.ADMIN,
                202L, null, null, null, null, null, 0, 20);

        assertThat(HistoryTradeQueryService.userFiltered(query)).isTrue();
        assertThat(HistoryTradeQueryService.buildFrom(query)).contains("left join order_history");
        assertThat(HistoryTradeQueryService.buildWhere(query, null))
                .isEqualTo(" where (taker_oh.user_id = 202 or maker_oh.user_id = 202)");
    }

    @Test
    void symbolIsEscapedAsSqlLiteral() {
        HistoryTradeQuery query = new HistoryTradeQuery(
                HistoryTradeQuery.Scope.ADMIN,
                0L, null, null, "x' or '1'='1", null, null, 0, 20);

        assertThat(HistoryTradeQueryService.buildWhere(query, "x' or '1'='1"))
                .isEqualTo(" where t.symbol = 'x'' or ''1''=''1'");
    }

    @Test
    void parsesJoinedAndPlainRowsIntoItems() {
        PgWireClient.ResultSet joined = new PgWireClient.ResultSet(
                List.of("trade_id", "symbol", "taker_side", "price", "quantity", "amount",
                        "taker_order_id", "maker_order_id", "executed_at_micros",
                        "user_role", "user_side", "user_order_id"),
                List.of(List.of(
                        "800002", "BTCUSDT", "BUY", "99", "1", "99",
                        "700009", "700001", "1577836820000000",
                        "MAKER", "SELL", "700001")));

        assertThat(HistoryTradeQueryService.parseItems(joined)).containsExactly(
                new HistoryTradeItem(
                        800002L, "BTCUSDT", "BUY", 99L, 1L, 99L,
                        700009L, 700001L, 1_577_836_820_000_000L,
                        "MAKER", "SELL", 700001L));

        PgWireClient.ResultSet plain = new PgWireClient.ResultSet(
                List.of("trade_id", "symbol", "taker_side", "price", "quantity", "amount",
                        "taker_order_id", "maker_order_id", "executed_at_micros"),
                List.of(List.of(
                        "800001", "BTCUSDT", "BUY", "100", "2", "200",
                        "700003", "700002", "1577836810000000")));

        assertThat(HistoryTradeQueryService.parseItems(plain)).containsExactly(
                new HistoryTradeItem(
                        800001L, "BTCUSDT", "BUY", 100L, 2L, 200L,
                        700003L, 700002L, 1_577_836_810_000_000L,
                        null, null, null));
    }

    @Test
    void rejectsInvalidTradeQueryParameters() {
        assertThatThrownBy(() -> new HistoryTradeQuery(
                HistoryTradeQuery.Scope.USER, 0L, null, null, null,
                null, null, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("userId");
        assertThatThrownBy(() -> new HistoryTradeQuery(
                HistoryTradeQuery.Scope.ADMIN, 0L, 0L, null, null,
                null, null, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("tradeId");
        assertThatThrownBy(() -> new HistoryTradeQuery(
                HistoryTradeQuery.Scope.ADMIN, 0L, null, 0L, null,
                null, null, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("orderId");
        assertThatThrownBy(() -> new HistoryTradeQuery(
                HistoryTradeQuery.Scope.ADMIN, 0L, null, null, null,
                2_000L, 1_000L, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("from");
        assertThatThrownBy(() -> new HistoryTradeQuery(
                HistoryTradeQuery.Scope.ADMIN, 0L, null, null, null,
                null, null, -1, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("page");
        assertThatThrownBy(() -> new HistoryTradeQuery(
                HistoryTradeQuery.Scope.ADMIN, 0L, null, null, null,
                null, null, 0, HistoryTradeQuery.MAX_PAGE_SIZE + 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("size");
    }
}
