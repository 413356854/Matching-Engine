package com.exchange.bootstrap.tools;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.market.Side;
import com.exchange.gateway.net.GatewayFrames;
import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.OrderAcceptedDecoder;
import java.io.DataInputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * Local TCP gateway smoke client: sends a resting sell then a crossing buy and verifies
 * that both requests are accepted into the Gateway→Aeron queue.
 *
 * <p>OrderAccepted 只代表请求已受理；Gateway 不再返回系统 orderId（由 WAL 分配），
 * 同步响应回传用户 clientOrderId，真实 orderId 与成交/订单状态由后续委托通知下发。</p>
 *
 * <pre>
 * 用法：GatewaySmokeClientMain [host] [port] [symbolId]
 *                            [sellerAccount] [buyerAccount] [price] [qty]
 * 默认：127.0.0.1 9090 1 202 101 101 10
 * </pre>
 */
public final class GatewaySmokeClientMain {

    private GatewaySmokeClientMain() {
    }

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 9090;
        int symbolId = args.length > 2 ? Integer.parseInt(args[2]) : 1;
        long sellerAccount = args.length > 3 ? Long.parseLong(args[3]) : 202L;
        long buyerAccount = args.length > 4 ? Long.parseLong(args[4]) : 101L;
        long price = args.length > 5 ? Long.parseLong(args[5]) : 101L;
        long quantity = args.length > 6 ? Long.parseLong(args[6]) : 10L;
        try (Socket socket = new Socket(host, port)) {
            socket.setSoTimeout(8_000);
            OutputStream out = socket.getOutputStream();
            DataInputStream in = new DataInputStream(socket.getInputStream());

            long now = System.currentTimeMillis();
            write(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(new OrderRequest(
                    0L, sellerAccount, symbolId, Side.SELL.code(), (byte) 0,
                    price, quantity, "smoke-sell", now)));
            List<Response> sell = read(in, 1);
            require(sell.get(0).type == GatewayFrames.TYPE_ORDER_ACCEPTED, "sell accepted");
            requireAccepted(sell.get(0), "smoke-sell");

            write(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(new OrderRequest(
                    0L, buyerAccount, symbolId, Side.BUY.code(), (byte) 0,
                    price, quantity, "smoke-buy", now + 1)));
            List<Response> buy = read(in, 1);
            require(buy.get(0).type == GatewayFrames.TYPE_ORDER_ACCEPTED, "buy accepted");
            requireAccepted(buy.get(0), "smoke-buy");
            System.out.printf(
                    "SMOKE_OK symbolId=%d sellClientOrderId=smoke-sell buyClientOrderId=smoke-buy "
                            + "accepted=2 (orderId/status will be pushed later)%n",
                    symbolId);
        }
    }

    private static void requireAccepted(Response response, String expectedClientOrderId) {
        UnsafeBuffer buffer = new UnsafeBuffer(response.payload());
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        OrderAcceptedDecoder decoder = new OrderAcceptedDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
        require(decoder.clientOrderId().equals(expectedClientOrderId),
                "accepted echoes clientOrderId " + expectedClientOrderId);
        require(decoder.orderId() == 0L, "accepted orderId placeholder 0");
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

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException("smoke failed: " + message);
        }
    }
}
