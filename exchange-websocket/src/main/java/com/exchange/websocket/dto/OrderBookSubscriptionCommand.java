package com.exchange.websocket.dto;

/**
 * 客户端发来的订阅指令。
 *
 * <p>盘口示例：{@code {"action":"subscribe","symbol":"BTC-USDT","depth":20}}；
 * {@code {"action":"unsubscribe"}}。委托通知示例：
 * {@code {"action":"subscribeUser","userId":1001}}；{@code {"action":"unsubscribeUser"}}。
 * {@code depth} 缺省时使用服务端默认值，超出上限按配置截断；未知字段被忽略，便于协议向前兼容。</p>
 */
public record OrderBookSubscriptionCommand(
        String action, String symbol, Integer depth, Long userId) {

    /** 兼容仅盘口订阅的 3 参数构造。 */
    public OrderBookSubscriptionCommand(String action, String symbol, Integer depth) {
        this(action, symbol, depth, null);
    }
}
