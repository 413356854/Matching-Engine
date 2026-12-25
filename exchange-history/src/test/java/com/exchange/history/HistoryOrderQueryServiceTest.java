package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HistoryOrderQueryServiceTest {

    private static final QuestDbConfig CONFIG = new QuestDbConfig(
            "127.0.0.1", 19000, 18812, 19009,
            "admin", "quest", "qdb_matching_flash",
            true, 1_024, 1, 50, 1_000, 200,
            Map.of(1, "BTCUSDT", 2, "ETHUSDT"),
            Map.of(0, "BTC", 1, "USDT"), false);

    @Test
    void userQueryBuildsAllFiltersAndLiteralSafeSql() {
        HistoryOrderQuery query = new HistoryOrderQuery(
                HistoryOrderQuery.Scope.USER,
                101L,
                42L,
                "btc/usdt",
                List.of("FILLED, CANCELED"),
                1_700_000_000_000_000L,
                1_700_000_001_000_000L,
                1,
                20);
        String symbol = HistoryOrderQueryService.resolveStoredSymbol(CONFIG, query.symbol());
        assertThat(symbol).isEqualTo("BTCUSDT");

        String where = HistoryOrderQueryService.buildWhere(query, symbol);

        assertThat(where).isEqualTo(
                " where user_id = 101 and order_id = 42 and symbol = 'BTCUSDT'"
                        + " and status in ('FILLED', 'CANCELED')"
                        + " and created_at >= cast(1700000000000000 as timestamp)"
                        + " and created_at <= cast(1700000001000000 as timestamp)");
        assertThat(HistoryOrderQueryService.buildCountSql(where))
                .isEqualTo("select count() from order_history" + where);
        assertThat(HistoryOrderQueryService.buildPageSql(where, 20L, 40L))
                .isEqualTo("select order_id, user_id, symbol, side, status, price, quantity,"
                        + " filled_quantity, remaining_quantity,"
                        + " cast(created_at as long) as created_at_micros,"
                        + " cast(updated_at as long) as updated_at_micros"
                        + " from order_history" + where
                        + " order by updated_at desc, order_id desc limit 20, 40");
    }

    @Test
    void adminQueryWithoutUserDoesNotFilterByUser() {
        HistoryOrderQuery query = new HistoryOrderQuery(
                HistoryOrderQuery.Scope.ADMIN,
                0L, null, null, List.of(), null, null, 0, 20);

        String where = HistoryOrderQueryService.buildWhere(query, null);

        assertThat(where).isEmpty();
        assertThat(HistoryOrderQueryService.buildCountSql(where))
                .isEqualTo("select count() from order_history");
        assertThat(HistoryOrderQueryService.buildPageSql(where, 0L, 20L))
                .endsWith(" order by updated_at desc, order_id desc limit 0, 20");
    }

    @Test
    void adminQueryWithUserFiltersThatUser() {
        HistoryOrderQuery query = new HistoryOrderQuery(
                HistoryOrderQuery.Scope.ADMIN,
                202L, null, null, List.of(), null, null, 0, 20);

        assertThat(HistoryOrderQueryService.buildWhere(query, null))
                .isEqualTo(" where user_id = 202");
    }

    @Test
    void symbolAndStatusAreEscapedAsSqlLiterals() {
        HistoryOrderQuery query = new HistoryOrderQuery(
                HistoryOrderQuery.Scope.ADMIN,
                0L, null, "x' or '1'='1", List.of("FILLED"), null, null, 0, 20);

        String where = HistoryOrderQueryService.buildWhere(query, "x' or '1'='1");

        assertThat(where).contains("symbol = 'x'' or ''1''=''1'");
    }

    @Test
    void resolveStoredSymbolAcceptsConfiguredNameWithAnySeparator() {
        assertThat(HistoryOrderQueryService.resolveStoredSymbol(CONFIG, "BTCUSDT"))
                .isEqualTo("BTCUSDT");
        assertThat(HistoryOrderQueryService.resolveStoredSymbol(CONFIG, "BTC-USDT"))
                .isEqualTo("BTCUSDT");
        assertThat(HistoryOrderQueryService.resolveStoredSymbol(CONFIG, " eth_usdt "))
                .isEqualTo("ETHUSDT");
        assertThat(HistoryOrderQueryService.resolveStoredSymbol(CONFIG, "unknown"))
                .isEqualTo("UNKNOWN");
    }

    @Test
    void parsesCountAndItemsFromQuestDbTextResults() {
        assertThat(HistoryOrderQueryService.parseCount(new PgWireClient.ResultSet(
                List.of("count()"), List.of(List.of("3"))))).isEqualTo(3L);
        assertThat(HistoryOrderQueryService.parseCount(new PgWireClient.ResultSet(
                List.of("count()"), List.of()))).isZero();

        PgWireClient.ResultSet rows = new PgWireClient.ResultSet(
                List.of("order_id", "user_id", "symbol", "side", "status", "price",
                        "quantity", "filled_quantity", "remaining_quantity",
                        "created_at_micros", "updated_at_micros"),
                List.of(List.of(
                        "42", "101", "BTCUSDT", "SELL", "CANCELED",
                        "99", "10", "4", "6",
                        "1700000000000000", "1700000000005000")));

        List<HistoryOrderItem> items = HistoryOrderQueryService.parseItems(rows);

        assertThat(items).containsExactly(new HistoryOrderItem(
                42L, 101L, "BTCUSDT", "SELL", "CANCELED",
                99L, 10L, 4L, 6L,
                1_700_000_000_000_000L, 1_700_000_000_005_000L));
    }

    @Test
    void rejectsInvalidQueryParameters() {
        assertThatThrownBy(() -> new HistoryOrderQuery(
                HistoryOrderQuery.Scope.USER, 0L, null, null, List.of(),
                null, null, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("userId");
        assertThatThrownBy(() -> new HistoryOrderQuery(
                HistoryOrderQuery.Scope.ADMIN, 0L, 0L, null, List.of(),
                null, null, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("orderId");
        assertThatThrownBy(() -> new HistoryOrderQuery(
                HistoryOrderQuery.Scope.ADMIN, 0L, null, null, List.of("BOGUS"),
                null, null, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("invalid status");
        assertThatThrownBy(() -> new HistoryOrderQuery(
                HistoryOrderQuery.Scope.ADMIN, 0L, null, null, List.of(),
                2_000L, 1_000L, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("from");
        assertThatThrownBy(() -> new HistoryOrderQuery(
                HistoryOrderQuery.Scope.ADMIN, 0L, null, null, List.of(),
                null, null, -1, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("page");
        assertThatThrownBy(() -> new HistoryOrderQuery(
                HistoryOrderQuery.Scope.ADMIN, 0L, null, null, List.of(),
                null, null, 0, HistoryOrderQuery.MAX_PAGE_SIZE + 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("size");
    }

    @Test
    void allStatusTokenDisablesStatusFilter() {
        HistoryOrderQuery query = new HistoryOrderQuery(
                HistoryOrderQuery.Scope.ADMIN, 0L, null, null, List.of("FILLED,ALL"),
                null, null, 0, 20);

        assertThat(query.statuses()).isEmpty();
    }
}
