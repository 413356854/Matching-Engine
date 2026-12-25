package com.exchange.websocket.service;

import io.netty.channel.Channel;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;

/**
 * 统一的 WebSocket 文本发送入口。
 *
 * <p>发送前检查连接活跃与可写性：已经关闭的连接直接注销；积压超过 Netty 写水位（慢客户端）
 * 时主动断开并注销，避免拖慢 200ms 推送线程。发送失败同样清理会话。</p>
 */
public final class OrderBookSessionSender {

    private static final Logger LOG = System.getLogger(OrderBookSessionSender.class.getName());

    private final OrderBookSubscriptionRegistry registry;

    public OrderBookSessionSender(OrderBookSubscriptionRegistry registry) {
        if (registry == null) {
            throw new IllegalArgumentException("registry must not be null");
        }
        this.registry = registry;
    }

    public void send(Channel channel, String payload) {
        if (channel == null || payload == null) {
            return;
        }
        if (!channel.isActive()) {
            registry.remove(channel);
            return;
        }
        if (!channel.isWritable()) {
            registry.remove(channel);
            LOG.log(Level.DEBUG, "order book websocket slow consumer closed: {0}", channel.id());
            channel.close();
            return;
        }
        channel.writeAndFlush(new TextWebSocketFrame(payload)).addListener(future -> {
            if (!future.isSuccess()) {
                registry.remove(channel);
                LOG.log(Level.DEBUG,
                        "order book websocket send failed, channel={0}: {1}",
                        channel.id(), String.valueOf(future.cause()));
                channel.close();
            }
        });
    }

    void closeQuietly(Channel channel) {
        if (channel == null) {
            return;
        }
        try {
            channel.close();
        } catch (RuntimeException ignored) {
            // 连接已经不可用，关闭失败无需再处理。
        }
    }
}
