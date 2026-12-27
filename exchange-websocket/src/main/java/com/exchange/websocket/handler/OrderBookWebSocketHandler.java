package com.exchange.websocket.handler;

import com.exchange.websocket.config.WebSocketProperties;
import com.exchange.websocket.dto.OrderBookSubscriptionCommand;
import com.exchange.websocket.service.OrderBookMessageCodec;
import com.exchange.websocket.service.OrderBookPushService;
import com.exchange.websocket.service.OrderBookSessionSender;
import com.exchange.websocket.service.OrderBookSubscriptionRegistry;
import com.exchange.websocket.service.SymbolDirectory;
import com.exchange.websocket.vo.OrderBookMessage;
import com.exchange.websocket.vo.OrderNotificationMessage;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.Locale;

/**
 * {@code /ws/orderbook} 的业务消息处理：解析订阅指令、维护会话订阅并回执。
 *
 * <p>协议见 {@code com.exchange.websocket.package-info}。订阅成功后立即回执并推送首帧，
 * 之后由 {@link OrderBookPushService} 按固定周期推送（默认 200ms）。</p>
 */
public final class OrderBookWebSocketHandler
        extends SimpleChannelInboundHandler<TextWebSocketFrame> {

    private static final Logger LOG =
            System.getLogger(OrderBookWebSocketHandler.class.getName());
    private static final String ACTION_SUBSCRIBE = "subscribe";
    private static final String ACTION_UNSUBSCRIBE = "unsubscribe";
    private static final String ACTION_SUBSCRIBE_USER = "subscribeuser";
    private static final String ACTION_UNSUBSCRIBE_USER = "unsubscribeuser";

    private final OrderBookSubscriptionRegistry registry;
    private final OrderBookMessageCodec codec;
    private final OrderBookPushService pushService;
    private final OrderBookSessionSender sender;
    private final WebSocketProperties properties;
    private final SymbolDirectory symbols;

    public OrderBookWebSocketHandler(
            OrderBookSubscriptionRegistry registry,
            OrderBookMessageCodec codec,
            OrderBookPushService pushService,
            OrderBookSessionSender sender,
            WebSocketProperties properties,
            SymbolDirectory symbols) {
        this.registry = registry;
        this.codec = codec;
        this.pushService = pushService;
        this.sender = sender;
        this.properties = properties;
        this.symbols = symbols;
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext context, Object event)
            throws Exception {
        if (event instanceof WebSocketServerProtocolHandler.HandshakeComplete) {
            registry.register(context.channel());
            LOG.log(Level.DEBUG,
                    "order book websocket connected: {0}", context.channel().id());
        }
        super.userEventTriggered(context, event);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext context, TextWebSocketFrame frame) {
        Channel channel = context.channel();
        OrderBookSubscriptionCommand command;
        try {
            command = codec.readCommand(frame.text());
        } catch (RuntimeException ex) {
            sendError(channel, null, "MESSAGE_INVALID");
            return;
        }
        if (command == null) {
            sendError(channel, null, "MESSAGE_INVALID");
            return;
        }
        String action = command.action() == null
                ? ""
                : command.action().strip().toLowerCase(Locale.ROOT);
        switch (action) {
            case ACTION_SUBSCRIBE -> handleSubscribe(channel, command);
            case ACTION_UNSUBSCRIBE -> handleUnsubscribe(channel);
            case ACTION_SUBSCRIBE_USER -> handleSubscribeUser(channel, command);
            case ACTION_UNSUBSCRIBE_USER -> handleUnsubscribeUser(channel);
            default -> sendError(channel, null, "ACTION_INVALID");
        }
    }

    private void handleSubscribe(Channel channel, OrderBookSubscriptionCommand command) {
        String rawSymbol = command.symbol();
        if (rawSymbol == null || rawSymbol.isBlank()) {
            sendError(channel, null, "SYMBOL_REQUIRED");
            return;
        }
        Integer symbolId = symbols.resolve(rawSymbol);
        if (symbolId == null) {
            sendError(channel, rawSymbol.strip().toUpperCase(Locale.ROOT), "SYMBOL_INVALID");
            return;
        }
        int depth = command.depth() == null ? properties.defaultDepth() : command.depth();
        if (depth <= 0) {
            sendError(channel, symbols.name(symbolId), "DEPTH_INVALID");
            return;
        }
        depth = Math.min(depth, properties.maxDepth());
        String symbol = symbols.name(symbolId);

        registry.subscribe(channel, symbolId, symbol, depth);
        sender.send(channel, codec.write(OrderBookMessage.subscribed(symbol, depth)));
        pushService.pushNow(channel, symbolId, symbol, depth);
    }

    private void handleUnsubscribe(Channel channel) {
        registry.unsubscribe(channel);
        sender.send(channel, codec.write(OrderBookMessage.unsubscribed()));
    }

    private void handleSubscribeUser(Channel channel, OrderBookSubscriptionCommand command) {
        Long userId = command.userId();
        if (userId == null) {
            sendError(channel, null, "USER_REQUIRED");
            return;
        }
        if (userId <= 0L) {
            sendError(channel, null, "USER_INVALID");
            return;
        }
        registry.subscribeUser(channel, userId);
        sender.send(channel, codec.write(OrderNotificationMessage.userSubscribed(userId)));
    }

    private void handleUnsubscribeUser(Channel channel) {
        registry.unsubscribeUser(channel);
        sender.send(channel, codec.write(OrderNotificationMessage.userUnsubscribed()));
    }

    @Override
    public void channelInactive(ChannelHandlerContext context) throws Exception {
        registry.remove(context.channel());
        LOG.log(Level.DEBUG,
                "order book websocket closed: {0}", context.channel().id());
        super.channelInactive(context);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
        registry.remove(context.channel());
        LOG.log(Level.DEBUG,
                "order book websocket transport error, channel={0}: {1}",
                context.channel().id(), String.valueOf(cause));
        context.close();
    }

    private void sendError(Channel channel, String symbol, String reason) {
        sender.send(channel, codec.write(OrderBookMessage.error(symbol, reason)));
    }
}
