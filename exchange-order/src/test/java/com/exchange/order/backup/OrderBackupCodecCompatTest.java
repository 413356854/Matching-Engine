package com.exchange.order.backup;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/** 旧版备份 JSON（OrderEntry 无 clientOrderId 字段）仍必须可反序列化，缺失字段归一为空串。 */
class OrderBackupCodecCompatTest {

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    @Test
    void decodesLegacyOrderEntryWithoutClientOrderId() {
        String legacyJson = """
                {
                  "module": "ORDER",
                  "slot": 1,
                  "walFile": "order-00000000000000000001.bin",
                  "walFileIndex": 0,
                  "walSequence": 7,
                  "createdAtMillis": 1700000000000,
                  "orders": [
                    {
                      "orderId": 11,
                      "userId": 101,
                      "symbolId": 1,
                      "side": 1,
                      "orderType": 0,
                      "price": 100,
                      "quantity": 5,
                      "requestedAmount": 0,
                      "filledQuantity": 0,
                      "filledAmount": 0,
                      "status": 0,
                      "frozenAccountId": 1,
                      "frozenRemaining": 5,
                      "freezeId": 11,
                      "correlationId": 99,
                      "createdAtMicros": 1700000000000000,
                      "submittedAtMicros": 1700000000000000,
                      "updatedAtMicros": 1700000000000000,
                      "archived": false
                    }
                  ],
                  "books": []
                }
                """;
        OrderBackupCodec.Document document =
                MAPPER.readValue(legacyJson, OrderBackupCodec.Document.class);
        assertThat(document.orders()).hasSize(1);
        OrderBackupState.OrderEntry entry = document.orders().get(0);
        assertThat(entry.orderId()).isEqualTo(11L);
        assertThat(entry.clientOrderId()).isEmpty();
    }
}
