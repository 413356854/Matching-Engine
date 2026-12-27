package com.exchange.websocket.service;

import com.exchange.websocket.dto.OrderBookSubscriptionCommand;
import com.exchange.websocket.vo.OrderBookMessage;
import com.exchange.websocket.vo.OrderNotificationMessage;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * WebSocket 消息编解码（Jackson 3 独立 JsonMapper）。
 *
 * <p>关闭未知字段失败，客户端在指令中追加字段不会影响旧服务端解析；输出消息中值为
 * {@code null} 的字段由 {@link OrderBookMessage} 上的 {@code @JsonInclude} 省略。</p>
 */
public final class OrderBookMessageCodec {

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    public OrderBookSubscriptionCommand readCommand(String payload) {
        if (payload == null || payload.isBlank()) {
            throw new IllegalArgumentException("empty websocket command");
        }
        return MAPPER.readValue(payload, OrderBookSubscriptionCommand.class);
    }

    public String write(OrderBookMessage message) {
        return MAPPER.writeValueAsString(message);
    }

    public String write(OrderNotificationMessage message) {
        return MAPPER.writeValueAsString(message);
    }
}
