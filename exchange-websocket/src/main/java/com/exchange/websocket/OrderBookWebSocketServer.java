package com.exchange.websocket;

import com.exchange.common.kline.KlineInterval;
import com.exchange.common.notify.OrderNotificationRecord;
import com.exchange.marketdata.trade.RecentTradeCache;
import com.exchange.websocket.config.WebSocketProperties;
import com.exchange.websocket.handler.OrderBookWebSocketHandler;
import com.exchange.websocket.service.KlineSnapshotCache;
import com.exchange.websocket.service.OrderBookMessageCodec;
import com.exchange.websocket.service.OrderBookPushService;
import com.exchange.websocket.service.OrderBookSessionSender;
import com.exchange.websocket.service.OrderBookSnapshotCache;
import com.exchange.websocket.service.OrderBookSubscriptionRegistry;
import com.exchange.websocket.service.OrderNotificationPushService;
import com.exchange.websocket.service.SymbolDirectory;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.util.ReferenceCountUtil;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Netty WebSocket 盘口推送服务端（原生 WebSocket，不引入 STOMP/SockJS）。
 *
 * <p>端点默认 {@code /ws/orderbook}（端口 9108）。握手前按 {@code websocket.allowed-origins}
 * 校验 Origin；握手后由 {@link OrderBookWebSocketHandler} 处理订阅指令，由
 * {@link OrderBookPushService} 按 {@code websocket.push-interval-ms}（默认 200ms）推送
 * 盘口快照。</p>
 */
public final class OrderBookWebSocketServer implements AutoCloseable {

    private final WebSocketProperties properties;
    private final OrderBookSubscriptionRegistry registry;
    private final OrderBookMessageCodec codec;
    private final OrderBookSessionSender sender;
    private final OrderBookPushService pushService;
    private final OrderNotificationPushService notificationPushService;
    private final SymbolDirectory symbols;
    private MultiThreadIoEventLoopGroup bossGroup;
    private MultiThreadIoEventLoopGroup workerGroup;
    private Channel channel;

    public OrderBookWebSocketServer(
            WebSocketProperties properties,
            SymbolDirectory symbols,
            OrderBookSnapshotCache cache) {
        this(properties, symbols, cache, new RecentTradeCache(),
                new KlineSnapshotCache(List.of(KlineInterval.values())));
    }

    public OrderBookWebSocketServer(
            WebSocketProperties properties,
            SymbolDirectory symbols,
            OrderBookSnapshotCache cache,
            RecentTradeCache tradeCache,
            KlineSnapshotCache klineCache) {
        if (properties == null) {
            throw new IllegalArgumentException("properties must not be null");
        }
        if (symbols == null) {
            throw new IllegalArgumentException("symbols must not be null");
        }
        if (cache == null) {
            throw new IllegalArgumentException("cache must not be null");
        }
        if (tradeCache == null || klineCache == null) {
            throw new IllegalArgumentException("market data caches must not be null");
        }
        this.properties = properties;
        this.symbols = symbols;
        this.registry = new OrderBookSubscriptionRegistry();
        this.codec = new OrderBookMessageCodec();
        this.sender = new OrderBookSessionSender(registry);
        this.pushService = new OrderBookPushService(
                cache, tradeCache, klineCache, registry, codec, sender,
                properties.pushIntervalMs());
        this.notificationPushService = new OrderNotificationPushService(
                registry, codec, symbols, sender);
    }

    /** 启动服务并返回实际绑定端口（配置端口为 0 时由系统分配随机端口）。 */
    public int start() throws InterruptedException {
        bossGroup = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        workerGroup = new MultiThreadIoEventLoopGroup(2, NioIoHandler.newFactory());
        try {
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childOption(ChannelOption.SO_KEEPALIVE, true)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel socketChannel) {
                            socketChannel.pipeline()
                                    .addLast(new HttpServerCodec())
                                    .addLast(new HttpObjectAggregator(65_536))
                                    .addLast(new OriginCheckHandler(
                                            properties.allowedOrigins()))
                                    .addLast(new WebSocketServerProtocolHandler(
                                            properties.path()))
                                    .addLast(new OrderBookWebSocketHandler(
                                            registry, codec, pushService, sender,
                                            properties, symbols));
                        }
                    });
            channel = bootstrap.bind(properties.port()).sync().channel();
            pushService.start();
            return port();
        } catch (InterruptedException | RuntimeException e) {
            close();
            throw e;
        }
    }

    public int port() {
        if (channel == null) {
            return -1;
        }
        return ((java.net.InetSocketAddress) channel.localAddress()).getPort();
    }

    public String path() {
        return properties.path();
    }

    public OrderBookSubscriptionRegistry registry() {
        return registry;
    }

    public OrderBookPushService pushService() {
        return pushService;
    }

    public OrderNotificationPushService orderNotificationPushService() {
        return notificationPushService;
    }

    /** 消费队列解码出的单条委托通知：按 userId 推给已订阅连接，无订阅直接丢弃。 */
    public void onOrderNotification(int slot, long position, OrderNotificationRecord record) {
        notificationPushService.dispatch(slot, position, record);
    }

    /** 握手 Origin 白名单匹配：逗号分隔，支持精确匹配与 {@code *} 通配。 */
    static boolean originAllowed(String allowedOrigins, String origin) {
        if (allowedOrigins == null || allowedOrigins.isBlank()) {
            return true;
        }
        for (String entry : allowedOrigins.split(",")) {
            String pattern = entry.strip();
            if (pattern.isEmpty()) {
                continue;
            }
            if ("*".equals(pattern)) {
                return true;
            }
            if (origin == null || origin.isBlank()) {
                continue;
            }
            if (pattern.indexOf('*') < 0) {
                if (pattern.equalsIgnoreCase(origin)) {
                    return true;
                }
            } else if (wildcardMatch(pattern, origin)) {
                return true;
            }
        }
        return false;
    }

    private static boolean wildcardMatch(String pattern, String value) {
        StringBuilder regex = new StringBuilder(pattern.length() + 8);
        regex.append('^');
        StringBuilder literal = new StringBuilder();
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '*') {
                if (literal.length() > 0) {
                    regex.append(Pattern.quote(literal.toString()));
                    literal.setLength(0);
                }
                regex.append(".*");
            } else {
                literal.append(c);
            }
        }
        if (literal.length() > 0) {
            regex.append(Pattern.quote(literal.toString()));
        }
        regex.append('$');
        return Pattern.compile(regex.toString(), Pattern.CASE_INSENSITIVE)
                .matcher(value)
                .matches();
    }

    @Override
    public void close() {
        pushService.close();
        try {
            if (channel != null) {
                channel.close().sync();
            }
            if (workerGroup != null) {
                workerGroup.shutdownGracefully().sync();
            }
            if (bossGroup != null) {
                bossGroup.shutdownGracefully().sync();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** 握手前校验 Origin；不通过时直接返回 403 并断开连接。 */
    private static final class OriginCheckHandler extends ChannelInboundHandlerAdapter {

        private final String allowedOrigins;

        private OriginCheckHandler(String allowedOrigins) {
            this.allowedOrigins = allowedOrigins;
        }

        @Override
        public void channelRead(ChannelHandlerContext context, Object message) {
            if (message instanceof FullHttpRequest request) {
                String origin = request.headers().get(HttpHeaderNames.ORIGIN);
                if (!originAllowed(allowedOrigins, origin)) {
                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(
                            HttpVersion.HTTP_1_1,
                            HttpResponseStatus.FORBIDDEN,
                            Unpooled.EMPTY_BUFFER);
                    response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, 0);
                    response.headers().set(
                            HttpHeaderNames.CONNECTION, "close");
                    context.writeAndFlush(response)
                            .addListener(ChannelFutureListener.CLOSE);
                    ReferenceCountUtil.release(message);
                    return;
                }
            }
            context.fireChannelRead(message);
        }
    }
}
