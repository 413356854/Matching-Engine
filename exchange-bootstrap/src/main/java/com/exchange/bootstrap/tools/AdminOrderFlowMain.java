package com.exchange.bootstrap.tools;

import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.market.Side;
import com.exchange.gateway.net.GatewayFrames;
import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.OrderAcceptedDecoder;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 端到端冒烟：admin 新增用户 → admin 充值 → Gateway 下单 → 请求受理入队。
 *
 * <p>覆盖 BTC-USDT / ETH-USDT 两个交易对：卖方挂单、买方吃单，校验 ORDER_ACCEPTED 帧。
 * 请求端现在只确认委托已入队，真实撮合/成交状态由后续订单状态回推链路负责。</p>
 *
 * <pre>
 * 用法：AdminOrderFlowMain [--admin=http://127.0.0.1:8081] [--host=127.0.0.1] [--port=9090]
 *                          [--pair=BTC-USDT:100:10] [--pair=ETH-USDT:20:5]
 *
 * --pair 顺序必须与 config/market.properties 的 market.symbols 一致（symbolId = 下标 + 1）。
 * </pre>
 */
public final class AdminOrderFlowMain {

    private static final String PASSWORD = "E2e-Passw0rd";
    private static final long QUOTE_DEPOSIT = 1_000_000L;

    private final HttpClient http;
    private final String adminUrl;
    private final String host;
    private final int port;
    private final List<Pair> pairs;

    private AdminOrderFlowMain(HttpClient http, String adminUrl, String host, int port, List<Pair> pairs) {
        this.http = http;
        this.adminUrl = adminUrl;
        this.host = host;
        this.port = port;
        this.pairs = pairs;
    }

    /** 交易对 + 价格 + 数量（价格/数量为最小单位整数）。 */
    private record Pair(String symbol, long price, long quantity) {
        String baseAsset() {
            return symbol.substring(0, symbol.indexOf('-'));
        }

        String quoteAsset() {
            return symbol.substring(symbol.indexOf('-') + 1);
        }
    }

    private record User(long id, String username) {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> options = parseArgs(args);
        String admin = options.getOrDefault("admin", "http://127.0.0.1:8081");
        String host = options.getOrDefault("host", "127.0.0.1");
        int port = Integer.parseInt(options.getOrDefault("port", "9090"));
        List<Pair> pairs = parsePairs(options);
        AdminOrderFlowMain main = new AdminOrderFlowMain(
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build(),
                admin, host, port, pairs);
        int failures = main.run();
        if (failures > 0) {
            throw new IllegalStateException(failures + " order-flow scenario(s) failed");
        }
        System.out.println("ADMIN_ORDER_FLOW_OK pairs=" + pairs.size());
    }

    private int run() throws Exception {
        long stamp = System.currentTimeMillis();
        User buyer = createUser("e2e-buyer-" + stamp, "E2E Buyer");
        User seller = createUser("e2e-seller-" + stamp, "E2E Seller");
        System.out.printf("ADMIN_USER role=buyer id=%d username=%s%n",
                buyer.id(), buyer.username());
        System.out.printf("ADMIN_USER role=seller id=%d username=%s%n",
                seller.id(), seller.username());

        for (String quote : quoteAssets()) {
            deposit(buyer, quote, QUOTE_DEPOSIT);
        }
        Map<String, Long> baseQuantities = new LinkedHashMap<>();
        for (Pair pair : pairs) {
            baseQuantities.merge(pair.baseAsset(), pair.quantity(), Math::max);
        }
        for (Map.Entry<String, Long> entry : baseQuantities.entrySet()) {
            deposit(seller, entry.getKey(), entry.getValue());
        }

        int failures = 0;
        try (Socket socket = new Socket(host, port)) {
            socket.setSoTimeout(8_000);
            OutputStream out = socket.getOutputStream();
            DataInputStream in = new DataInputStream(socket.getInputStream());
            int symbolId = 0;
            for (Pair pair : pairs) {
                symbolId++;
                try {
                    scenario(out, in, symbolId, pair, seller, buyer);
                } catch (RuntimeException e) {
                    failures++;
                    System.err.printf("ORDER_FLOW_FAIL pair=%s reason=%s%n", pair.symbol(), e.getMessage());
                }
            }
        }
        return failures;
    }

    private void scenario(
            OutputStream out, DataInputStream in, int symbolId, Pair pair, User seller, User buyer)
            throws IOException {
        submit(out, new OrderRequest(
                0L, seller.id(), symbolId, Side.SELL.code(), (byte) 0,
                pair.price(), pair.quantity(), "e2e-sell", System.currentTimeMillis()));
        List<Response> resting = readFrames(in, 1);
        requireAccepted(resting.get(0), "e2e-sell");

        submit(out, new OrderRequest(
                0L, buyer.id(), symbolId, Side.BUY.code(), (byte) 0,
                pair.price(), pair.quantity(), "e2e-buy", System.currentTimeMillis()));
        List<Response> taker = readFrames(in, 1);
        requireAccepted(taker.get(0), "e2e-buy");
        System.out.printf(
                "ORDER_FLOW pair=%s symbolId=%d price=%d qty=%d sellClientOrderId=%s "
                        + "buyClientOrderId=%s accepted=2 (orderId/status pushed asynchronously)%n",
                pair.symbol(), symbolId, pair.price(), pair.quantity(), "e2e-sell", "e2e-buy");
    }

    private static void requireAccepted(Response response, String expectedClientOrderId) {
        require(response.type == GatewayFrames.TYPE_ORDER_ACCEPTED,
                expectedClientOrderId + " accepted");
        UnsafeBuffer buffer = new UnsafeBuffer(response.payload());
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        OrderAcceptedDecoder decoder = new OrderAcceptedDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
        require(decoder.clientOrderId().equals(expectedClientOrderId),
                "gateway accepted echoes clientOrderId " + expectedClientOrderId);
        require(decoder.orderId() == 0L,
                "gateway accepted orderId placeholder 0 (assigned by WAL)");
    }

    private User createUser(String username, String displayName) throws Exception {
        String body = post(adminUrl + "/api/admin/users", String.format(
                "{\"username\":\"%s\",\"password\":\"%s\",\"displayName\":\"%s\"}",
                username, PASSWORD, displayName));
        long id = jsonLong(body, "id");
        return new User(id, username);
    }

    private void deposit(User user, String account, long amount) throws Exception {
        int accountId = MarketRegistry.load().accountId(account);
        if (accountId < 0) {
            throw new IllegalStateException("unknown account: " + account);
        }
        String body = post(adminUrl + "/api/admin/users/" + user.id() + "/deposit", String.format(
                "{\"accountId\":%d,\"amount\":%d}", accountId, amount));
        String status = jsonString(body, "status");
        require("APPLIED".equals(status), "deposit status " + status + " for " + account);
        System.out.printf("DEPOSIT userId=%d accountId=%d amount=%d status=%s availableAfter=%d%n",
                user.id(), accountId, amount, status, jsonLong(body, "availableAfter"));
    }

    private String post(String url, String json) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            throw new IllegalStateException(
                    "POST " + url + " -> HTTP " + response.statusCode() + " " + response.body());
        }
        return response.body();
    }

    private List<String> quoteAssets() {
        Set<String> quotes = new LinkedHashSet<>();
        for (Pair pair : pairs) {
            quotes.add(pair.quoteAsset());
        }
        return new ArrayList<>(quotes);
    }

    private void submit(OutputStream out, OrderRequest order) throws IOException {
        byte[] frame = GatewayFrames.frame(
                GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(order));
        out.write(frame);
        out.flush();
    }

    private record Response(short type, byte[] payload) {
    }

    private static List<Response> readFrames(DataInputStream in, int count) throws IOException {
        List<Response> frames = new ArrayList<>(count);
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

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> options = new LinkedHashMap<>();
        for (String arg : args) {
            if (!arg.startsWith("--")) {
                continue;
            }
            int equals = arg.indexOf('=');
            if (equals > 0) {
                options.put(arg.substring(2, equals), arg.substring(equals + 1));
            }
        }
        // --pair 可重复：保留顺序，单独解析
        List<String> pairArgs = new ArrayList<>();
        for (String arg : args) {
            if (arg.startsWith("--pair=")) {
                pairArgs.add(arg.substring("--pair=".length()));
            }
        }
        options.put("pairs", String.join(";", pairArgs));
        return options;
    }

    private static List<Pair> parsePairs(Map<String, String> options) {
        String raw = options.getOrDefault("pairs", "");
        List<Pair> pairs = new ArrayList<>();
        if (raw.isBlank()) {
            pairs.add(new Pair("BTC-USDT", 100L, 10L));
            pairs.add(new Pair("ETH-USDT", 20L, 5L));
            return pairs;
        }
        for (String entry : raw.split(";")) {
            if (entry.isBlank()) {
                continue;
            }
            String[] parts = entry.split(":");
            if (parts.length != 3) {
                throw new IllegalArgumentException(
                        "invalid --pair (expected SYMBOL:PRICE:QTY): " + entry);
            }
            pairs.add(new Pair(
                    parts[0].trim().toUpperCase(Locale.ROOT),
                    Long.parseLong(parts[1].trim()),
                    Long.parseLong(parts[2].trim())));
        }
        if (pairs.isEmpty()) {
            throw new IllegalArgumentException("at least one --pair is required");
        }
        return pairs;
    }

    private static long jsonLong(String json, String field) {
        Matcher matcher = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*(-?\\d+)")
                .matcher(json);
        if (!matcher.find()) {
            throw new IllegalStateException("missing numeric field '" + field + "' in " + json);
        }
        return Long.parseLong(matcher.group(1));
    }

    private static String jsonString(String json, String field) {
        Matcher matcher = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*\"([^\"]*)\"")
                .matcher(json);
        if (!matcher.find()) {
            throw new IllegalStateException("missing string field '" + field + "' in " + json);
        }
        return matcher.group(1);
    }

}
