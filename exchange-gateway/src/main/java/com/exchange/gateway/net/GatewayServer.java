package com.exchange.gateway.net;

import com.exchange.gateway.order.GatewayOrderHandler;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;

/** Netty TCP gateway server (length+type+SBE frames). */
public final class GatewayServer implements AutoCloseable {

    private final int configuredPort;
    private final GatewayOrderHandler orderHandler;
    private final int maxRequestsPerSecond;
    private MultiThreadIoEventLoopGroup bossGroup;
    private MultiThreadIoEventLoopGroup workerGroup;
    private Channel channel;

    public GatewayServer(int port, GatewayOrderHandler orderHandler, int maxRequestsPerSecond) {
        this.configuredPort = port;
        this.orderHandler = orderHandler;
        this.maxRequestsPerSecond = maxRequestsPerSecond;
    }

    /** Starts the server and returns the actual bound port. */
    public int start() throws InterruptedException {
        bossGroup = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        workerGroup = new MultiThreadIoEventLoopGroup(2, NioIoHandler.newFactory());
        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel socketChannel) {
                        socketChannel.pipeline()
                                .addLast(new LengthFieldBasedFrameDecoder(
                                        GatewayFrames.MAX_FRAME_BYTES, 0, 4, 0, 4))
                                .addLast(new GatewayHandler(orderHandler, maxRequestsPerSecond));
                    }
                });
        channel = bootstrap.bind(configuredPort).sync().channel();
        return ((java.net.InetSocketAddress) channel.localAddress()).getPort();
    }

    public int port() {
        return channel == null ? -1 : ((java.net.InetSocketAddress) channel.localAddress()).getPort();
    }

    @Override
    public void close() {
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
}