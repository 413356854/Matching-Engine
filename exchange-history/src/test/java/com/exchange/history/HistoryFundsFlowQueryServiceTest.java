package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HistoryFundsFlowQueryServiceTest {

    private static final QuestDbConfig CONFIG = new QuestDbConfig(
            "127.0.0.1", 19000, 18812, 19009,
            "admin", "quest", "qdb_matching_flash",
            true, 1_024, 1, 50, 1_000, 200,
            Map.of(1, "BTCUSDT", 2, "ETHUSDT"),
            Map.of(0, "BTC", 1, "USDT", 2, "ETH"), false);

    @Test
    void userQueryBuildsAllFiltersAndLiteralSafeSql() {
        HistoryFundsFlowQuery query = new HistoryFundsFlowQuery(
                HistoryFundsFlowQuery.Scope.USER,
                101L,
                "usdt",
                List.of("FREEZE, SETTLE"),
                42L,
                900L,
                1_700_000_000_000_000L,
                1_700_000_001_000_000L,
                1,
                20);
        String account = HistoryFundsFlowQueryService.resolveStoredAccount(
                CONFIG, query.account());
        assertThat(account).isEqualTo("USDT");

        String where = HistoryFundsFlowQueryService.buildWhere(query, account);

        assertThat(where).isEqualTo(
                " where user_id = 101 and account = 'USDT'"
                        + " and op in ('FREEZE', 'SETTLE')"
                        + " and order_id = 42 and trade_id = 900"
                        + " and occurred_at >= cast(1700000000000000 as timestamp)"
                        + " and occurred_at <= cast(1700000001000000 as timestamp)");
        assertThat(HistoryFundsFlowQueryService.buildCountSql(where))
                .isEqualTo("select count() from mf_funds_flow" + where);
        assertThat(HistoryFundsFlowQueryService.buildPageSql(where, 20L, 40L))
                .isEqualTo("select event_id, user_id, account, op, order_id, trade_id, amount,"
                        + " available_after, frozen_after,"
                        + " cast(occurred_at as long) as occurred_at_micros"
                        + " from mf_funds_flow" + where
                        + " order by occurred_at desc, event_id desc limit 20, 40");
    }

    @Test
    void adminQueryWithoutUserDoesNotFilterByUser() {
        HistoryFundsFlowQuery query = new HistoryFundsFlowQuery(
                HistoryFundsFlowQuery.Scope.ADMIN,
                0L, null, List.of(), null, null, null, null, 0, 20);

        String where = HistoryFundsFlowQueryService.buildWhere(query, null);

        assertThat(where).isEmpty();
        assertThat(HistoryFundsFlowQueryService.buildCountSql(where))
                .isEqualTo("select count() from mf_funds_flow");
        assertThat(HistoryFundsFlowQueryService.buildPageSql(where, 0L, 20L))
                .endsWith(" order by occurred_at desc, event_id desc limit 0, 20");
    }

    @Test
    void adminQueryWithUserFiltersThatUser() {
        HistoryFundsFlowQuery query = new HistoryFundsFlowQuery(
                HistoryFundsFlowQuery.Scope.ADMIN,
                202L, null, List.of(), null, null, null, null, 0, 20);

        assertThat(HistoryFundsFlowQueryService.userFiltered(query)).isTrue();
        assertThat(HistoryFundsFlowQueryService.buildWhere(query, null))
                .isEqualTo(" where user_id = 202");
    }

    @Test
    void accountAndOpAreEscapedOrValidated() {
        HistoryFundsFlowQuery escaped = new HistoryFundsFlowQuery(
                HistoryFundsFlowQuery.Scope.ADMIN,
                0L, "x' or '1'='1", List.of("FREEZE"), null, null, null, null, 0, 20);
        assertThat(HistoryFundsFlowQueryService.buildWhere(escaped, "x' or '1'='1"))
                .contains("account = 'x'' or ''1''=''1'");

        assertThatThrownBy(() -> new HistoryFundsFlowQuery(
                HistoryFundsFlowQuery.Scope.ADMIN,
                0L, null, List.of("BOGUS"), null, null, null, null, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("invalid op");
    }

    @Test
    void resolveStoredAccountMatchesConfiguredNameCaseInsensitively() {
        assertThat(HistoryFundsFlowQueryService.resolveStoredAccount(CONFIG, "USDT"))
                .isEqualTo("USDT");
        assertThat(HistoryFundsFlowQueryService.resolveStoredAccount(CONFIG, " usdt "))
                .isEqualTo("USDT");
        assertThat(HistoryFundsFlowQueryService.resolveStoredAccount(CONFIG, "btc"))
                .isEqualTo("BTC");
        assertThat(HistoryFundsFlowQueryService.resolveStoredAccount(CONFIG, "unknown"))
                .isEqualTo("UNKNOWN");
        assertThat(HistoryFundsFlowQueryService.resolveStoredAccount(CONFIG, " "))
                .isNull();
    }

    @Test
    void parsesCountAndItemsFromQuestDbTextResults() {
        assertThat(HistoryOrderQueryService.parseCount(new PgWireClient.ResultSet(
                List.of("count()"), List.of(List.of("2"))))).isEqualTo(2L);

        PgWireClient.ResultSet rows = new PgWireClient.ResultSet(
                List.of("event_id", "user_id", "account", "op", "order_id", "trade_id",
                        "amount", "available_after", "frozen_after", "occurred_at_micros"),
                List.of(List.of(
                        "101", "101", "USDT", "FREEZE", "9", "0",
                        "1000", "999000", "1000", "1700000000000000")));

        List<HistoryFundsFlowItem> items = HistoryFundsFlowQueryService.parseItems(rows);

        assertThat(items).containsExactly(new HistoryFundsFlowItem(
                101L, 101L, "USDT", "FREEZE", 9L, 0L,
                1_000L, 999_000L, 1_000L, 1_700_000_000_000_000L));
    }

    @Test
    void rejectsInvalidQueryParameters() {
        assertThatThrownBy(() -> new HistoryFundsFlowQuery(
                HistoryFundsFlowQuery.Scope.USER, 0L, null, List.of(),
                null, null, null, null, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("userId");
        assertThatThrownBy(() -> new HistoryFundsFlowQuery(
                HistoryFundsFlowQuery.Scope.ADMIN, 0L, null, List.of(),
                0L, null, null, null, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("orderId");
        assertThatThrownBy(() -> new HistoryFundsFlowQuery(
                HistoryFundsFlowQuery.Scope.ADMIN, 0L, null, List.of(),
                null, 0L, null, null, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("tradeId");
        assertThatThrownBy(() -> new HistoryFundsFlowQuery(
                HistoryFundsFlowQuery.Scope.ADMIN, 0L, null, List.of(),
                null, null, 2_000L, 1_000L, 0, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("from");
        assertThatThrownBy(() -> new HistoryFundsFlowQuery(
                HistoryFundsFlowQuery.Scope.ADMIN, 0L, null, List.of(),
                null, null, null, null, -1, 20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("page");
        assertThatThrownBy(() -> new HistoryFundsFlowQuery(
                HistoryFundsFlowQuery.Scope.ADMIN, 0L, null, List.of(),
                null, null, null, null, 0, HistoryFundsFlowQuery.MAX_PAGE_SIZE + 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("size");
    }

    @Test
    void allOpTokenDisablesOpFilter() {
        HistoryFundsFlowQuery query = new HistoryFundsFlowQuery(
                HistoryFundsFlowQuery.Scope.ADMIN, 0L, null, List.of("FREEZE,ALL"),
                null, null, null, null, 0, 20);

        assertThat(query.ops()).isEmpty();
    }
}
