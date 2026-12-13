package com.exchange.bootstrap.tools;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import com.exchange.gateway.net.GatewayFrames;
import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.OrderAcceptedDecoder;
import com.exchange.transport.sbe.OrderUpdateDecoder;
import com.exchange.transport.sbe.TradeDecoder;
import java.io.DataInputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * Local TCP gateway smoke client: sends a resting sell then a crossing buy and verifies
 * accepted/trade/update frames. Usage: GatewaySmokeClientMain <host> <port> [baseOrderId].
 */
public final class GatewaySmokeClientMain {

    private GatewaySmokeClientMain() {
    }

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 9090;
        long baseOrderId = args.length > 2 ? Long.parseLong(args[2]) : 1001L;
        try (Socket socket = new Socket(host, port)) {
            socket.setSoTimeout(8_000);
            OutputStream out = socket.getOutputStream();
            DataInputStream in = new DataInputStream(socket.getInputStream());

            long now = System.currentTimeMillis();
            write(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(new OrderRequest(
                    baseOrderId, 202L, 1, Side.SELL.code(), (byte) 0, 101L, 10L, "smoke-sell", now)));
            List<Response> sell = read(in, 2);
            require(sell.get(0).type == GatewayFrames.TYPE_ORDER_ACCEPTED, "sell accepted");
            require(sell.get(1).type == GatewayFrames.TYPE_ORDER_UPDATE, "sell update");

            write(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(new OrderRequest(
                    baseOrderId + 1L, 101L, 1, Side.BUY.code(), (byte) 0, 101L, 10L, "smoke-buy", now + 1)));
            List<Response> buy = read(in, 3);
            require(buy.get(0).type == GatewayFrames.TYPE_ORDER_ACCEPTED, "buy accepted");
            require(buy.get(1).type == GatewayFrames.TYPE_TRADE, "buy trade");
            require(buy.get(2).type == GatewayFrames.TYPE_ORDER_UPDATE, "buy update");

            TradeDecoder trade = tradeDecoder(buy.get(1).payload);
            OrderUpdateDecoder update = updateDecoder(buy.get(2).payload);
            require(trade.price() == 101L && trade.quantity() == 10L, "trade price/qty");
            require(update.status() == com.exchange.transport.sbe.OrderStatus.FILLED, "buy filled");
            System.out.printf("SMOKE_OK tradeId=%d price=%d qty=%d status=%s%n",
                    trade.tradeId(), trade.price(), trade.quantity(), update.status());
        }
    }

    private record Response(short type, byte[] payload) {
    }

    private static void write(OutputStream out, short type, byte[] payload) throws Exception {
        out.write(GatewayFrames.frame(type, payload));
        out.flush();
    }

    private static List<Response> read(DataInputStream in, int count) throws Exception {
        java.util.ArrayList<Response> frames = new java.util.ArrayList<>();
        for (int i = 0; i < count; i++) {
            int length = in.readInt();
            short type = in.readShort();
            byte[] payload = new byte[length - 2];
            in.readFully(payload);
            frames.add(new Response(type, payload));
        }
        return frames;
    }

    private static TradeDecoder tradeDecoder(byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        return new TradeDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
    }

    private static OrderUpdateDecoder updateDecoder(byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        return new OrderUpdateDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException("smoke failed: " + message);
        }
    }
}