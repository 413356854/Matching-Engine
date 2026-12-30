package com.exchange.bootstrap.tools;

import com.exchange.bootstrap.config.LoadTestConfig;
import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.market.Side;
import com.exchange.gateway.net.GatewayFrames;
import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.OrderAcceptedDecoder;
import com.exchange.transport.sbe.OrderListResponseDecoder;
import com.exchange.transport.sbe.OrderRejectedDecoder;
import java.io.DataInputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 主链压测客户端：4 个用户、BTC-USDT / ETH-USDT 两个交易对、多连接持续下单。
 *
 * <p>为了在 10k orders/s 下保持盘口稳定，采用“两个大额被动单 + 持续吃单”的模式：</p>
 * <ul>
 *   <li>BTC maker 预挂 SELL {@code btcMakerQty @ btcPrice}</li>
 *   <li>ETH maker 预挂 BUY {@code ethMakerQty @ ethPrice}</li>
 *   <li>压测线程交替发送：BTC taker BUY 1 @ btcPrice、ETH taker SELL 1 @ ethPrice</li>
 * </ul>
 *
 * <p>请求端现在只等待 Gateway 将委托写入 Aeron 队列并返回 ORDER_ACCEPTED；
 * 本工具测量的是“提交 → 入队受理”延迟，不代表后续撮合/成交完成。真实订单状态
 * 由后续订单状态回推链路负责。压测结束后仍会提交撤销两个 maker 单的请求。</p>
 *
 * <pre>
 * 用法：
 * MainchainLoadTestMain [--admin=http://127.0.0.1:8081] [--host=127.0.0.1] [--port=9090]
 *                       [--rate=10000] [--duration=100] [--connections=128]
 *                       [--btc-price=100] [--eth-price=20]
 * </pre>
 */
public final class MainchainLoadTestMain {

    private static final String PASSWORD = "LoadTest-Passw0rd!";
    private static final int BTC_SYMBOL = 1;
    private static final int ETH_SYMBOL = 2;
    private static final long QUANTITY = 1L;
    private static final int MAX_FRAME = 1 * 1024 * 1024;
    private static final long BUFFER_BASE = 1_024L;
    private static final long BUFFER_QUOTE = 1_000_000L;

    private final Options options;
    private final HttpClient http;

    private record Options(
            String adminUrl,
            String host,
            int port,
            int rate,
            int durationSeconds,
            int connections,
            long btcPrice,
            long ethPrice) {
    }

    private record User(long id, String username) {
    }

    private record Frame(short type, byte[] payload) {
    }

    private record SenderResult(long[] latencies, int sent, int completed, String error) {
    }

    private MainchainLoadTestMain(Options options, HttpClient http) {
        this.options = options;
        this.http = http;
    }

    public static void main(String[] args) {
        Options options = options(args);
        System.out.printf(Locale.ROOT,
                "LOADTEST_CONFIG rate=%d duration_s=%d connections=%d symbols=BTC-USDT,ETH-USDT "
                        + "btc_price=%d eth_price=%d admin=%s gateway=%s:%d%n",
                options.rate(), options.durationSeconds(), options.connections(),
                options.btcPrice(), options.ethPrice(), options.adminUrl(),
                options.host(), options.port());
        try {
            boolean ok = new MainchainLoadTestMain(
                    options, HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build())
                    .run();
            System.out.println("LOADTEST_DONE status=" + (ok ? "OK" : "FAIL"));
            if (!ok) {
                System.exit(2);
            }
        } catch (Throwable t) {
            System.out.println("LOADTEST_FAIL " + t);
            t.printStackTrace(System.out);
            System.exit(1);
        }
    }

    private boolean run() throws Exception {
        int totalOrders = Math.multiplyExact(options.rate(), options.durationSeconds());
        if (totalOrders <= 0) {
            throw new IllegalArgumentException("rate * duration must be > 0");
        }
        int btcOrders = (totalOrders + 1) / 2;
        int ethOrders = totalOrders / 2;
        long btcMakerQty = btcOrders + BUFFER_BASE;
        long ethMakerQty = ethOrders + BUFFER_BASE;

        long stamp = System.currentTimeMillis();
        User btcMaker = createUser("lt-btc-maker-" + stamp, "LT BTC Maker");
        User ethMaker = createUser("lt-eth-maker-" + stamp, "LT ETH Maker");
        User btcTaker = createUser("lt-btc-taker-" + stamp, "LT BTC Taker");
        User ethTaker = createUser("lt-eth-taker-" + stamp, "LT ETH Taker");

        deposit(btcMaker, "BTC", btcMakerQty);
        deposit(ethMaker, "USDT", Math.multiplyExact(ethMakerQty, options.ethPrice()));
        deposit(btcTaker, "USDT",
                Math.addExact(Math.multiplyExact((long) btcOrders, options.btcPrice()), BUFFER_QUOTE));
        deposit(ethTaker, "ETH", ethOrders + BUFFER_BASE);

        long[] makerOrderIds = seedMakers(btcMaker, ethMaker, btcMakerQty, ethMakerQty);

        AtomicLong sent = new AtomicLong();
        AtomicLong completed = new AtomicLong();
        AtomicLong btcSent = new AtomicLong();
        AtomicLong ethSent = new AtomicLong();
        AtomicLong btcCompleted = new AtomicLong();
        AtomicLong ethCompleted = new AtomicLong();
        AtomicReference<String> firstError = new AtomicReference<>();
        CountDownLatch ready = new CountDownLatch(options.connections());
        CountDownLatch go = new CountDownLatch(1);
        AtomicLong startNanos = new AtomicLong();

        ExecutorService pool = Executors.newFixedThreadPool(options.connections(), runnable -> {
            Thread thread = new Thread(runnable, "loadtest-sender");
            thread.setDaemon(true);
            return thread;
        });
        List<Future<SenderResult>> futures = new ArrayList<>(options.connections());
        long durationNanos = options.durationSeconds() * 1_000_000_000L;
        for (int index = 0; index < options.connections(); index++) {
            final int threadIndex = index;
            futures.add(pool.submit(() -> sendLoop(
                    threadIndex,
                    options.connections(),
                    totalOrders,
                    options.rate(),
                    durationNanos,
                    startNanos,
                    ready,
                    go,
                    btcTaker,
                    ethTaker,
                    sent,
                    completed,
                    btcSent,
                    ethSent,
                    btcCompleted,
                    ethCompleted,
                    firstError)));
        }

        if (!ready.await(60, TimeUnit.SECONDS)) {
            pool.shutdownNow();
            throw new IllegalStateException("loadtest connections not ready within 60s");
        }
        long start = System.nanoTime();
        startNanos.set(start);
        go.countDown();
        System.out.printf(Locale.ROOT, "LOADTEST_START target_orders=%d rate=%d duration_s=%d%n",
                totalOrders, options.rate(), options.durationSeconds());

        long nextProgress = 10L;
        while (nextProgress <= options.durationSeconds()) {
            long sleepMs = 10_000L;
            long remainingMs = (options.durationSeconds() - (nextProgress - 10L)) * 1_000L;
            Thread.sleep(Math.max(1L, Math.min(sleepMs, remainingMs)));
            nextProgress += 10L;
            long elapsedNanos = System.nanoTime() - start;
            double elapsed = elapsedNanos / 1_000_000_000.0;
            long done = completed.get();
            System.out.printf(Locale.ROOT,
                    "LOADTEST_PROGRESS elapsed_s=%.1f sent=%d accepted=%d rate=%.0f in_flight=%d%n",
                    elapsed, sent.get(), done, elapsed > 0 ? done / elapsed : 0.0,
                    sent.get() - done);
        }

        List<SenderResult> results = new ArrayList<>(futures.size());
        for (Future<SenderResult> future : futures) {
            try {
                results.add(future.get(options.durationSeconds() + 120L, TimeUnit.SECONDS));
            } catch (Exception e) {
                firstError.compareAndSet(null, "sender join failed: " + e);
                results.add(new SenderResult(new long[0], 0, 0, e.toString()));
            }
        }
        pool.shutdownNow();
        long end = System.nanoTime();

        long[] allLatencies = new long[(int) completed.get()];
        int latencyCount = 0;
        int senderSent = 0;
        int senderCompleted = 0;
        for (SenderResult result : results) {
            senderSent += result.sent();
            senderCompleted += result.completed();
            int copy = Math.min(result.completed(), result.latencies().length);
            System.arraycopy(result.latencies(), 0, allLatencies, latencyCount, copy);
            latencyCount += copy;
            if (result.error() != null) {
                firstError.compareAndSet(null, result.error());
            }
        }
        allLatencies = Arrays.copyOf(allLatencies, latencyCount);

        long totalSent = sent.get();
        long totalCompleted = completed.get();
        long failed = totalSent - totalCompleted;
        long notSent = totalOrders - totalSent;
        double elapsedSeconds = Math.max((end - start) / 1_000_000_000.0,
                options.durationSeconds());
        double achievedRate = totalCompleted / elapsedSeconds;

        printLatency("all", allLatencies);
        System.out.printf(Locale.ROOT,
                "LOADTEST_RESULT target=%d sent=%d accepted=%d failed=%d not_sent=%d "
                        + "elapsed_s=%.3f achieved_rate=%.0f btc_sent=%d btc_accepted=%d "
                        + "eth_sent=%d eth_accepted=%d%n",
                totalOrders, totalSent, totalCompleted, failed, notSent,
                (end - start) / 1_000_000_000.0, achievedRate,
                btcSent.get(), btcCompleted.get(), ethSent.get(), ethCompleted.get());
        if (firstError.get() != null) {
            System.out.println("LOADTEST_FIRST_ERROR " + firstError.get());
        }
        printMetrics();
        cleanupMakers(btcMaker, ethMaker, makerOrderIds[0], makerOrderIds[1]);

        long allowedShortfall = Math.max(10L, totalOrders / 1_000L);
        boolean ok = failed == 0L
                && notSent <= allowedShortfall
                && senderSent == totalSent
                && senderCompleted == totalCompleted
                && totalCompleted >= totalOrders - allowedShortfall;
        System.out.printf(Locale.ROOT,
                "LOADTEST_VERDICT target=%d accepted=%d achieved_rate=%.0f "
                        + "success_ratio=%.4f failed=%d not_sent=%d%n",
                totalOrders, totalCompleted, achievedRate,
                totalOrders == 0 ? 0.0 : (double) totalCompleted / totalOrders, failed, notSent);
        return ok;
    }

    private SenderResult sendLoop(
            int threadIndex,
            int threadCount,
            int totalOrders,
            int rate,
            long durationNanos,
            AtomicLong startNanos,
            CountDownLatch ready,
            CountDownLatch go,
            User btcTaker,
            User ethTaker,
            AtomicLong sent,
            AtomicLong completed,
            AtomicLong btcSent,
            AtomicLong ethSent,
            AtomicLong btcCompleted,
            AtomicLong ethCompleted,
            AtomicReference<String> firstError) {
        int perThread = totalOrders / threadCount;
        int remainder = totalOrders % threadCount;
        int count = perThread + (threadIndex < remainder ? 1 : 0);
        long[] latencies = new long[count];
        int localSent = 0;
        int localCompleted = 0;

        Session session = null;
        boolean readyCounted = false;
        try {
            session = new Session();
            ready.countDown();
            readyCounted = true;
            if (!go.await(60, TimeUnit.SECONDS)) {
                return new SenderResult(latencies, 0, 0, "start latch timeout");
            }
            long start = startNanos.get();
            long deadline = start + durationNanos;
            for (int i = 0; i < count; i++) {
                long sequence = threadIndex + (long) i * threadCount;
                long due = start + sequence * 1_000_000_000L / rate;
                if (!awaitUntil(due, deadline)) {
                    break;
                }
                boolean btc = (sequence & 1L) == 0L;
                long t0 = System.nanoTime();
                sent.incrementAndGet();
                if (btc) {
                    btcSent.incrementAndGet();
                } else {
                    ethSent.incrementAndGet();
                }
                localSent++;

                session.submit(btc
                        ? order(btcTaker.id(), BTC_SYMBOL, Side.BUY,
                                options.btcPrice(), "lt-btc-buy-" + sequence)
                        : order(ethTaker.id(), ETH_SYMBOL, Side.SELL,
                                options.ethPrice(), "lt-eth-sell-" + sequence));
                readTakerResult(session, btc);
                long t1 = System.nanoTime();
                latencies[localCompleted] = t1 - t0;
                localCompleted++;
                completed.incrementAndGet();
                if (btc) {
                    btcCompleted.incrementAndGet();
                } else {
                    ethCompleted.incrementAndGet();
                }
            }
            return new SenderResult(latencies, localSent, localCompleted, null);
        } catch (Exception e) {
            firstError.compareAndSet(null, "thread=" + threadIndex + " " + e);
            return new SenderResult(latencies, localSent, localCompleted, e.toString());
        } finally {
            if (!readyCounted) {
                ready.countDown();
            }
            if (session != null) {
                try {
                    session.close();
                } catch (Exception ignored) {
                    // best effort
                }
            }
        }
    }

    private void readTakerResult(Session session, boolean btc) throws Exception {
        Frame first = session.readFrame();
        if (first.type() == GatewayFrames.TYPE_ORDER_REJECTED) {
            OrderRejectedDecoder rejected = rejected(first);
            throw new IllegalStateException("order rejected: reason=" + rejected.reason());
        }
        OrderAcceptedDecoder accepted = accepted(first);
        // Gateway 不再返回系统 orderId，由 WAL 分配后经委托通知下发；同步帧回传 clientOrderId。
        check(accepted.orderId() == 0L, "accepted orderId placeholder 0");
        check(accepted.symbolId() == (btc ? BTC_SYMBOL : ETH_SYMBOL), "accepted symbolId");
    }

    private long[] seedMakers(
            User btcMaker,
            User ethMaker,
            long btcMakerQty,
            long ethMakerQty) throws Exception {
        try (Session session = new Session()) {
            session.submit(order(btcMaker.id(), BTC_SYMBOL, Side.SELL,
                    options.btcPrice(), "lt-btc-maker", btcMakerQty));
            expectMakerAccepted(session, BTC_SYMBOL, "BTC", "lt-btc-maker");
            // Gateway 不再返回 orderId：通过当前委托查询拿到 WAL 分配的系统 orderId 供收尾撤单。
            long btcMakerOrderId = session.queryActiveOrderId(
                    btcMaker.id(), BTC_SYMBOL, 15_000L);
            System.out.printf(Locale.ROOT,
                    "LOADTEST_MAKER symbol=BTC-USDT orderId=%d side=SELL price=%d qty=%d%n",
                    btcMakerOrderId, options.btcPrice(), btcMakerQty);

            session.submit(order(ethMaker.id(), ETH_SYMBOL, Side.BUY,
                    options.ethPrice(), "lt-eth-maker", ethMakerQty));
            expectMakerAccepted(session, ETH_SYMBOL, "ETH", "lt-eth-maker");
            long ethMakerOrderId = session.queryActiveOrderId(
                    ethMaker.id(), ETH_SYMBOL, 15_000L);
            System.out.printf(Locale.ROOT,
                    "LOADTEST_MAKER symbol=ETH-USDT orderId=%d side=BUY price=%d qty=%d%n",
                    ethMakerOrderId, options.ethPrice(), ethMakerQty);
            return new long[] {btcMakerOrderId, ethMakerOrderId};
        }
    }

    private long expectMakerAccepted(
            Session session, int symbolId, String label, String clientOrderId)
            throws Exception {
        Frame acceptedFrame = session.readFrame();
        if (acceptedFrame.type() == GatewayFrames.TYPE_ORDER_REJECTED) {
            throw new IllegalStateException(label + " maker rejected: " + rejected(acceptedFrame).reason());
        }
        OrderAcceptedDecoder accepted = accepted(acceptedFrame);
        check(accepted.orderId() == 0L, label + " maker accepted orderId placeholder 0");
        check(accepted.clientOrderId().equals(clientOrderId),
                label + " maker accepted echoes clientOrderId");
        check(accepted.symbolId() == symbolId, label + " maker accepted symbolId");
        return accepted.orderId();
    }

    private void cleanupMakers(
            User btcMaker, User ethMaker, long btcMakerOrderId, long ethMakerOrderId) {
        try (Session session = new Session()) {
            cancelAndPrint(session, btcMakerOrderId, btcMaker.id(), BTC_SYMBOL);
            cancelAndPrint(session, ethMakerOrderId, ethMaker.id(), ETH_SYMBOL);
        } catch (Exception e) {
            System.out.println("LOADTEST_CLEANUP_ERROR " + e);
        }
    }

    private void cancelAndPrint(Session session, long orderId, long userId, int symbolId)
            throws Exception {
        session.cancel(orderId, userId, symbolId);
        Frame acceptedFrame = session.readFrame();
        if (acceptedFrame.type() == GatewayFrames.TYPE_ORDER_REJECTED) {
            System.out.printf(Locale.ROOT, "LOADTEST_CANCEL orderId=%d status=REJECTED reason=%s%n",
                    orderId, rejected(acceptedFrame).reason());
            return;
        }
        accepted(acceptedFrame);
        System.out.printf(Locale.ROOT,
                "LOADTEST_CANCEL orderId=%d status=ACCEPTED (result pending push)%n", orderId);
    }

    private void printLatency(String label, long[] nanos) {
        if (nanos.length == 0) {
            System.out.printf(Locale.ROOT, "LOADTEST_LATENCY path=%s n=0%n", label);
            return;
        }
        double[] micros = new double[nanos.length];
        long total = 0L;
        for (int i = 0; i < nanos.length; i++) {
            micros[i] = nanos[i] / 1_000.0;
            total += nanos[i];
        }
        Arrays.sort(micros);
        double mean = total / 1_000.0 / micros.length;
        System.out.printf(Locale.ROOT,
                "LOADTEST_LATENCY path=%s n=%d p50_ms=%.2f p90_ms=%.2f p99_ms=%.2f "
                        + "p999_ms=%.2f mean_ms=%.2f min_ms=%.2f max_ms=%.2f%n",
                label, micros.length,
                percentile(micros, 50) / 1_000.0, percentile(micros, 90) / 1_000.0,
                percentile(micros, 99) / 1_000.0, percentile(micros, 99.9) / 1_000.0,
                mean / 1_000.0, micros[0] / 1_000.0, micros[micros.length - 1] / 1_000.0);
    }

    private static double percentile(double[] sortedMicros, double percentile) {
        int index = (int) Math.ceil(percentile / 100.0 * sortedMicros.length) - 1;
        index = Math.max(0, Math.min(sortedMicros.length - 1, index));
        return sortedMicros[index];
    }

    private void printMetrics() {
        System.out.printf(Locale.ROOT, "LOADTEST_METRICS gateway_requests=%d gateway_rejects=%d%n",
                metric("http://127.0.0.1:9101/metrics", "gateway_requests_total"),
                metric("http://127.0.0.1:9101/metrics", "gateway_rejects_total"));
        System.out.printf(Locale.ROOT, "LOADTEST_METRICS order_submitted=%d matching_trades=%d%n",
                metric("http://127.0.0.1:9102/metrics", "order_submitted_total"),
                metric("http://127.0.0.1:9102/metrics", "matching_trades_total"));
        System.out.printf(Locale.ROOT, "LOADTEST_METRICS account_settlements=%d%n",
                metric("http://127.0.0.1:9103/metrics", "account_settlements_total"));
    }

    private long metric(String url, String name) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build();
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() / 100 != 2) {
                return -1L;
            }
            Matcher matcher = Pattern.compile("(?m)^" + Pattern.quote(name) + "\\s+(\\d+)\\s*$")
                    .matcher(response.body());
            return matcher.find() ? Long.parseLong(matcher.group(1)) : -1L;
        } catch (Exception e) {
            return -1L;
        }
    }

    private User createUser(String username, String displayName) throws Exception {
        String body = post(options.adminUrl() + "/api/admin/users", String.format(
                "{\"username\":\"%s\",\"password\":\"%s\",\"displayName\":\"%s\"}",
                username, PASSWORD, displayName));
        User user = new User(jsonLong(body, "id"), username);
        System.out.printf(Locale.ROOT, "LOADTEST_USER role=%s id=%d username=%s%n",
                displayName, user.id(), user.username());
        return user;
    }

    private void deposit(User user, String account, long amount) throws Exception {
        int accountId = MarketRegistry.load().accountId(account);
        check(accountId >= 0, "unknown account " + account);
        String body = post(options.adminUrl() + "/api/admin/users/" + user.id() + "/deposit",
                String.format("{\"accountId\":%d,\"amount\":%d}", accountId, amount));
        String status = jsonString(body, "status");
        check("APPLIED".equals(status), "deposit status " + status);
        System.out.printf(Locale.ROOT,
                "LOADTEST_DEPOSIT userId=%d accountId=%d amount=%d status=%s availableAfter=%d%n",
                user.id(), accountId, amount, status, jsonLong(body, "availableAfter"));
    }

    private String post(String url, String json) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(15))
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            throw new IllegalStateException(
                    "POST " + url + " -> HTTP " + response.statusCode() + " " + response.body());
        }
        return response.body();
    }

    private OrderRequest order(
            long userId, int symbolId, Side side, long price, String clientOrderId) {
        return order(userId, symbolId, side, price, clientOrderId, QUANTITY);
    }

    private OrderRequest order(
            long userId, int symbolId, Side side, long price,
            String clientOrderId, long quantity) {
        return new OrderRequest(0L, userId, symbolId, side.code(), (byte) 0,
                price, quantity, clientOrderId, System.currentTimeMillis());
    }

    private static boolean awaitUntil(long dueNanos, long deadlineNanos) {
        long now = System.nanoTime();
        if (now >= deadlineNanos || dueNanos > deadlineNanos) {
            return false;
        }
        while (now < dueNanos) {
            LockSupport.parkNanos(dueNanos - now);
            now = System.nanoTime();
            if (now >= deadlineNanos) {
                return false;
            }
        }
        return true;
    }

    private static OrderAcceptedDecoder accepted(Frame frame) {
        check(frame.type() == GatewayFrames.TYPE_ORDER_ACCEPTED, "frame accepted=" + frame.type());
        UnsafeBuffer buffer = new UnsafeBuffer(frame.payload());
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        return new OrderAcceptedDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
    }

    private static OrderRejectedDecoder rejected(Frame frame) {
        check(frame.type() == GatewayFrames.TYPE_ORDER_REJECTED, "frame rejected=" + frame.type());
        UnsafeBuffer buffer = new UnsafeBuffer(frame.payload());
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        return new OrderRejectedDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException("loadtest check failed: " + message);
        }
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

    private static Options options(String[] args) {
        Map<String, String> raw = new HashMap<>();
        for (String arg : args) {
            if (!arg.startsWith("--")) {
                continue;
            }
            int equals = arg.indexOf('=');
            if (equals > 2) {
                raw.put(arg.substring(2, equals), arg.substring(equals + 1));
            }
        }
        LoadTestConfig file = LoadTestConfig.load();
        String admin = raw.getOrDefault("admin", "http://127.0.0.1:8081");
        String host = raw.getOrDefault("host", "127.0.0.1");
        int port = intArg(raw, "port", 9090);
        int rate = intArg(raw, "rate", file.targetRate());
        int duration = intArg(raw, "duration", file.durationSeconds());
        int connections = intArg(raw, "connections", file.connections());
        long btcPrice = longArg(raw, "btc-price", file.btcPrice());
        long ethPrice = longArg(raw, "eth-price", file.ethPrice());
        if (rate <= 0 || duration <= 0 || connections <= 0) {
            throw new IllegalArgumentException("rate/duration/connections must be > 0");
        }
        if (connections > 4_096) {
            throw new IllegalArgumentException("connections must be <= 4096");
        }
        long total = (long) rate * duration;
        if (total > 5_000_000L) {
            throw new IllegalArgumentException("rate * duration must be <= 5,000,000");
        }
        return new Options(admin, host, port, rate, duration, connections,
                btcPrice, ethPrice);
    }

    private static int intArg(Map<String, String> raw, String name, int defaultValue) {
        String value = raw.get(name);
        return value == null ? defaultValue : Integer.parseInt(value);
    }

    private static long longArg(Map<String, String> raw, String name, long defaultValue) {
        String value = raw.get(name);
        return value == null ? defaultValue : Long.parseLong(value);
    }

    private final class Session implements AutoCloseable {
        private final Socket socket;
        private final OutputStream out;
        private final DataInputStream in;

        Session() throws Exception {
            socket = new Socket();
            socket.connect(new InetSocketAddress(options.host(), options.port()), 10_000);
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(60_000);
            out = socket.getOutputStream();
            in = new DataInputStream(socket.getInputStream());
        }

        void submit(OrderRequest request) throws Exception {
            out.write(GatewayFrames.frame(
                    GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(request)));
            out.flush();
        }

        void cancel(long orderId, long userId, int symbolId) throws Exception {
            out.write(GatewayFrames.frame(
                    GatewayFrames.TYPE_CANCEL_ORDER,
                    GatewayFrames.encodeCancel(
                            orderId, userId, symbolId, "lt-cancel", System.currentTimeMillis())));
            out.flush();
        }

        /** 轮询当前委托查询，等待 maker 委托冻结生效并返回 WAL 分配的系统 orderId。 */
        long queryActiveOrderId(long userId, int symbolId, long timeoutMillis) throws Exception {
            long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
            while (true) {
                out.write(GatewayFrames.frame(
                        GatewayFrames.TYPE_ORDER_LIST_QUERY,
                        GatewayFrames.encodeOrderListQuery(
                                userId, symbolId, 0, 0, 10, System.currentTimeMillis())));
                out.flush();
                Frame frame = readFrame();
                if (frame.type() == GatewayFrames.TYPE_ORDER_LIST_RESPONSE) {
                    long orderId = firstOrderId(frame.payload());
                    if (orderId > 0L) {
                        return orderId;
                    }
                }
                if (System.nanoTime() >= deadline) {
                    throw new IllegalStateException(
                            "active maker order not found: userId=" + userId
                                    + " symbolId=" + symbolId);
                }
                LockSupport.parkNanos(100_000_000L);
            }
        }

        private static long firstOrderId(byte[] payload) {
            UnsafeBuffer buffer = new UnsafeBuffer(payload);
            MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
            OrderListResponseDecoder decoder = new OrderListResponseDecoder().wrap(
                    buffer, MessageHeaderDecoder.ENCODED_LENGTH,
                    header.blockLength(), header.version());
            OrderListResponseDecoder.OrdersDecoder orders = decoder.orders();
            if (orders.count() <= 0) {
                return 0L;
            }
            orders.next();
            return orders.orderId();
        }

        Frame readFrame() throws Exception {
            int length = in.readInt();
            if (length < 2 || length > MAX_FRAME) {
                throw new IllegalStateException("invalid frame length " + length);
            }
            short type = in.readShort();
            byte[] payload = new byte[length - 2];
            in.readFully(payload);
            return new Frame(type, payload);
        }

        @Override
        public void close() throws Exception {
            socket.close();
        }
    }
}
