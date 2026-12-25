package com.exchange.websocket.service;

import io.netty.channel.Channel;
import io.netty.channel.ChannelId;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 盘口订阅注册表：保存每个 WebSocket 连接当前的订阅。
 *
 * <p>一个连接同一时刻只订阅一个交易对：再次 {@link #subscribe} 会用新交易对/档位数替换旧订阅，
 * 对应前端切换交易对时“重新订阅”的行为。Netty {@link Channel#writeAndFlush} 本身线程安全，
 * 因此定时推送线程与连接事件循环线程可同时向同一连接写数据，无需额外的会话装饰器。</p>
 */
public final class OrderBookSubscriptionRegistry {

    private final ConcurrentMap<ChannelId, SessionState> sessions = new ConcurrentHashMap<>();

    /** 握手完成时登记连接（尚无订阅）。 */
    public void register(Channel channel) {
        if (channel == null) {
            return;
        }
        sessions.computeIfAbsent(channel.id(), ignored -> new SessionState(channel));
    }

    /** 订阅或重新订阅交易对：替换该连接的旧订阅。 */
    public void subscribe(Channel channel, int symbolId, String symbol, int depth) {
        if (channel == null) {
            return;
        }
        SessionState state = sessions.computeIfAbsent(
                channel.id(), ignored -> new SessionState(channel));
        state.subscription = new Subscription(symbolId, symbol, depth);
    }

    /** 清空订阅但保留连接，客户端之后仍可重新订阅。 */
    public void unsubscribe(Channel channel) {
        if (channel == null) {
            return;
        }
        SessionState state = sessions.get(channel.id());
        if (state != null) {
            state.subscription = null;
        }
    }

    /** 连接关闭 / 传输错误时移除会话。 */
    public void remove(Channel channel) {
        if (channel == null) {
            return;
        }
        sessions.remove(channel.id());
    }

    /** 当前所有有效订阅的只读快照，供定时推送任务分组使用。 */
    public List<Subscriber> subscribers() {
        List<Subscriber> subscribers = new ArrayList<>(sessions.size());
        for (SessionState state : sessions.values()) {
            Subscription subscription = state.subscription;
            if (subscription != null && state.channel.isActive()) {
                subscribers.add(new Subscriber(
                        state.channel, subscription.symbolId,
                        subscription.symbol, subscription.depth));
            }
        }
        return subscribers;
    }

    /** 当前订阅数（观测/测试用）。 */
    public int subscriberCount() {
        int count = 0;
        for (SessionState state : sessions.values()) {
            if (state.subscription != null) {
                count++;
            }
        }
        return count;
    }

    /** 当前登记连接数（含尚未订阅的连接）。 */
    public int connectionCount() {
        return sessions.size();
    }

    /** 一条有效订阅。 */
    public record Subscriber(Channel channel, int symbolId, String symbol, int depth) {
    }

    private record Subscription(int symbolId, String symbol, int depth) {
    }

    private static final class SessionState {

        private final Channel channel;
        private volatile Subscription subscription;

        private SessionState(Channel channel) {
            this.channel = channel;
        }
    }
}
