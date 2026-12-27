/**
 * WebSocket 行情推送模块：向前端交易页推送订单簿、最新成交与各周期最新 K 线。
 *
 * <p><b>数据链路</b>：Order Slot update 线程在每个 update 批次撮合结束后，对盘口版本发生变化的
 * 交易对读取前 N 档（默认 20 档，价格 / 档位聚合总数量 / 订单数），以
 * {@code OrderBookSnapshotCodec} 发到独立队列 {@code orderbook-aeron}（默认 Stream 1800）；
 * 本模块的 {@code OrderBookSnapshotConsumer} 消费后写入 {@code OrderBookSnapshotCache}。
 * 最新成交来自 Order 成交历史流 {@code order-slot-N-trade-aeron}（默认 1400+N）的只读扇出，
 * 由 {@code TradeStreamConsumer} 写入 {@code RecentTradeCache}；各周期最新 K 线来自 marketdata
 * 模块发到 {@code kline-aeron}（默认 Stream 1900）的当前 K 线快照，由
 * {@code KlineSnapshotConsumer} 写入 {@code KlineSnapshotCache}。
 * {@code OrderBookPushService} 按固定周期（默认 200ms）把订阅交易对的最新盘口、最新成交与
 * 各周期最新 K 线放在同一帧推给订阅连接。委托通知来自 Order update 线程按批次收集的通知
 * 结果集（freezeAck 下单成功/失败，撮合后覆盖为成交状态），经 {@code order-notify-aeron}
 * （默认 Stream 1950）由 {@code OrderNotificationConsumer} 解码，再由
 * {@code OrderNotificationPushService} 按 userId 查找已订阅连接推送；没有订阅用户的通知直接
 * 丢弃。本模块只读，不访问撮合引擎内存，也不修改订单簿 / 账户 / 委托状态。</p>
 *
 * <p><b>端点</b>：原生 WebSocket，默认 {@code ws://host:9108/ws/orderbook}（端口与路径见
 * {@code config/websocket.properties}）。一个连接同一时刻只订阅一个交易对；再次发送
 * {@code subscribe} 会替换旧订阅（对应前端切换交易对）。同一连接可另外用
 * {@code subscribeUser} 订阅指定 userId 的委托通知（不影响盘口订阅）。</p>
 *
 * <p><b>消息协议</b>：</p>
 * <pre>
 * 客户端 → 服务端：
 *   {"action":"subscribe","symbol":"BTC-USDT","depth":20}
 *   {"action":"unsubscribe"}
 *   {"action":"subscribeUser","userId":1001}
 *   {"action":"unsubscribeUser"}
 *
 * 服务端 → 客户端：
 *   {"type":"subscribed","symbol":"BTC-USDT","depth":20,"timestamp":"..."}
 *   {"type":"userSubscribed","userId":1001,"timestamp":"..."}
 *   {"type":"userUnsubscribed","timestamp":"..."}
 *   {"type":"orderNotification","orderId":123,"symbol":"BTC-USDT","status":"FILLED",
 *    "quantity":10,"filledQuantity":10,"filledAmount":1000,
 *    "submittedAt":"...","submittedAtMicros":...,"updatedAt":"...","updatedAtMicros":...,
 *    "notifiedAt":"...","notifiedAtMicros":...,
 *    "latencyMicros":...,"updateLatencyMicros":...,"notifyLatencyMicros":...}
 *   {"type":"orderNotification","orderId":124,"symbol":"BTC-USDT","status":"REJECTED",
 *    "quantity":2,"filledQuantity":0,"filledAmount":0,
 *    "reason":"INSUFFICIENT_FUNDS","submittedAt":"...","submittedAtMicros":...,
 *    "updatedAt":"...","updatedAtMicros":...,"notifiedAt":"...",
 *    "notifiedAtMicros":...,"latencyMicros":...,"updateLatencyMicros":...,
 *    "notifyLatencyMicros":...}
 *   {"type":"orderbook","symbol":"BTC-USDT","depth":20,"version":42,
 *    "bids":[{"price":100,"quantity":25,"orderCount":2},...],
 *    "asks":[{"price":101,"quantity":30,"orderCount":3},...],
 *    "bestBid":100,"bestAsk":101,
 *    "trades":[{"tradeId":1,"symbol":"BTC-USDT","price":100,"quantity":2,
 *               "amount":200,"takerSide":"BUY","executedAt":"..."}],
 *    "klines":[{"symbol":"BTC-USDT","interval":"1m","bucketStart":"...",
 *               "openPrice":100,"highPrice":102,"lowPrice":99,"closePrice":101,
 *               "volume":10,"amount":1009,"tradeCount":4}],
 *    "timestamp":"..."}
 *   {"type":"unsubscribed","timestamp":"..."}
 *   {"type":"error","symbol":"BTC-USDT","reason":"SYMBOL_INVALID","timestamp":"..."}
 * </pre>
 *
 * <p>价格与数量均为交易对最小单位整数（前端按交易对精度换算展示）；{@code bids} 按价格降序、
 * {@code asks} 按价格升序，买一 / 卖一在首位；{@code trades} 最新在前（最多 50 笔），
 * {@code klines} 各配置周期当前一根（按配置周期顺序）。订阅成功后立即收到 {@code subscribed}
 * 回执和首帧 {@code orderbook}，之后每 {@code websocket.push-interval-ms}（默认 200ms）推送一次。</p>
 *
 * <p>委托通知的延迟口径：从用户下单到达 Gateway（{@code submittedAt}）到用户收到状态通知
 * （{@code notifiedAt}），{@code latencyMicros = notifiedAtMicros - submittedAtMicros}
 * 为总延迟，{@code updateLatencyMicros} 为下单→状态事实更新，
 * {@code notifyLatencyMicros} 为状态更新→推送；不包含历史/持久化落库耗时。所有时间戳为
 * 高精度 epoch 微秒（非毫秒截断）及对应 ISO 字符串。</p>
 */
package com.exchange.websocket;
