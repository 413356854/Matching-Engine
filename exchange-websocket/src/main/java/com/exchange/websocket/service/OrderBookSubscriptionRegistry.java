package com.exchange.websocket.service;

import io.netty.channel.Channel;
import io.netty.channel.ChannelId;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 订阅注册表：保存每个 WebSocket 连接当前的盘口订阅与委托通知用户订阅。
 *
 * <p>一个连接同一时刻只订阅一个交易对：再次 {@link #subscribe} 会用新交易对/档位数替换旧订阅，
 * 对应前端切换交易对时“重新订阅”的行为；同时一个连接可订阅一个 userId 的委托通知，
 * 同一 userId 可被多个连接订阅。Netty {@link Channel#writeAndFlush} 本身线程安全，
 * 因此定时推送线程、委托通知消费线程与连接事件循环线程可同时向同一连接写数据，
 * 无需额外的会话装饰器。</p>
 */
public final class OrderBookSubscriptionRegistry {

    private final ConcurrentMap<ChannelId, SessionState> sessions = new ConcurrentHashMap<>();
    /** userId → 订阅该用户委托通知的连接集合；无订阅的用户不在表中。 */
    private final ConcurrentMap<Long, Set<Channel>> orderSubscribers = new ConcurrentHashMap<>();

    /** 握手完成时登记连接（尚无订阅）。 */
    public synchronized void register(Channel channel) {
        if (channel == null) {
            return;
        }
        sessions.computeIfAbsent(channel.id(), ignored -> new SessionState(channel));
    }

    /** 订阅或重新订阅交易对：替换该连接的旧订阅。 */
    public synchronized void subscribe(Channel channel, int symbolId, String symbol, int depth) {
        if (channel == null) {
            return;
        }
        SessionState state = sessions.computeIfAbsent(
                channel.id(), ignored -> new SessionState(channel));
        state.subscription = new Subscription(symbolId, symbol, depth);
    }

    /** 清空盘口订阅但保留连接，客户端之后仍可重新订阅。 */
    public synchronized void unsubscribe(Channel channel) {
        if (channel == null) {
            return;
        }
        SessionState state = sessions.get(channel.id());
        if (state != null) {
            state.subscription = null;
        }
    }

    /** 订阅/替换该连接的委托通知 userId；通知只推给已订阅该 userId 的连接。 */
    public synchronized void subscribeUser(Channel channel, long userId) {
        if (channel == null || userId <= 0L) {
            return;
        }
        SessionState state = sessions.computeIfAbsent(
                channel.id(), ignored -> new SessionState(channel));
        Long previous = state.orderUserId;
        if (previous != null && previous == userId) {
            return;
        }
        if (previous != null) {
            removeOrderChannel(previous, channel);
        }
        state.orderUserId = userId;
        orderSubscribers.compute(userId, (id, channels) -> {
            Set<Channel> set = channels == null ? ConcurrentHashMap.newKeySet() : channels;
            set.add(channel);
            return set;
        });
    }

    /** 取消该连接的委托通知订阅，不影响盘口订阅。 */
    public synchronized void unsubscribeUser(Channel channel) {
        if (channel == null) {
            return;
        }
        SessionState state = sessions.get(channel.id());
        if (state == null || state.orderUserId == null) {
            return;
        }
        Long previous = state.orderUserId;
        state.orderUserId = null;
        removeOrderChannel(previous, channel);
    }

    /** 连接关闭 / 传输错误时移除会话（同时清理盘口与委托通知订阅）。 */
    public synchronized void remove(Channel channel) {
        if (channel == null) {
            return;
        }
        SessionState state = sessions.remove(channel.id());
        if (state != null && state.orderUserId != null) {
            long previous = state.orderUserId;
            state.orderUserId = null;
            removeOrderChannel(previous, channel);
        }
    }

    /** 当前订阅指定 userId 委托通知的活跃连接快照；无订阅返回空列表。 */
    public List<Channel> orderSubscribers(long userId) {
        if (orderSubscribers.isEmpty()) {
            return List.of();
        }
        Set<Channel> channels = orderSubscribers.get(userId);
        if (channels == null || channels.isEmpty()) {
            return List.of();
        }
        List<Channel> active = new ArrayList<>(channels.size());
        for (Channel channel : channels) {
            if (channel.isActive()) {
                active.add(channel);
            }
        }
        return active;
    }

    /** 指定 userId 当前是否有活跃的委托通知订阅连接（消费端解码前过滤用）。 */
    public boolean hasOrderSubscriber(long userId) {
        if (orderSubscribers.isEmpty()) {
            return false;
        }
        Set<Channel> channels = orderSubscribers.get(userId);
        if (channels == null || channels.isEmpty()) {
            return false;
        }
        for (Channel channel : channels) {
            if (channel.isActive()) {
                return true;
            }
        }
        return false;
    }

    /** 当前委托通知订阅连接数（观测/测试用）。 */
    public int orderSubscriberCount() {
        int count = 0;
        for (Set<Channel> channels : orderSubscribers.values()) {
            for (Channel channel : channels) {
                if (channel.isActive()) {
                    count++;
                }
            }
        }
        return count;
    }

    private void removeOrderChannel(long userId, Channel channel) {
        orderSubscribers.computeIfPresent(userId, (id, channels) -> {
            channels.remove(channel);
            return channels.isEmpty() ? null : channels;
        });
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
        private Long orderUserId;

        private SessionState(Channel channel) {
            this.channel = channel;
        }
    }
}
