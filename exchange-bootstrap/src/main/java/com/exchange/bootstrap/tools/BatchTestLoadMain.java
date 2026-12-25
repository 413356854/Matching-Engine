package com.exchange.bootstrap.tools;

import com.exchange.bootstrap.config.LoadTestConfig;
import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.common.market.Side;
import java.net.URI;
import java.net.URLEncoder;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 通过 Gateway {@code POST /batchTest} 做 100k/s 主链压测。
 *
 * <p>按用户给定口径推导：</p>
 * <ul>
 *   <li>总量 100,000/s，BTC/ETH 各 50% → BTC 50,000/s</li>
 *   <li>BTC 买卖各半 → BUY 25,000/s；每用户 12,500/s → 8 用户（4 角色 × 2 人）</li>
 *   <li>BTC/ETH 的 BUY/SELL 各 2 人，每人 12,500/s，合计 100,000/s</li>
 * </ul>
 *
 * <p>为让每笔 taker 都有对手盘，启动时由 4 个角色各第一个用户挂一个大额 maker：
 * BTC SELL@101 / BTC BUY@99，ETH SELL@21 / ETH BUY@19；taker 对应吃单。</p>
 *
 * <pre>
 * 用法：BatchTestLoadMain [--admin=http://127.0.0.1:8081] [--host=127.0.0.1] [--batch-port=9105]
 *                          [--rate=100000] [--duration=120] [--per-user-rate=12500]
 *                          [--batch-size=12500] [--btc-share=0.5] [--buy-share=0.5]
 * </pre>
 */
public final class BatchTestLoadMain {

    private static final String PASSWORD = "BatchTest-Passw0rd!";
    private static final int QUANTITY = 1;
    private static final long MAKER_BUFFER = 100_000L;

    private final Options options;
    private final HttpClient http;

    private record Options(
            String adminUrl,
            String host,
            int batchPort,
            int rate,
            int durationSeconds,
            int perUserRate,
            int batchSize,
            double btcShare,
            double buyShare,
            boolean singleQueueRegistry) {
    }

    private enum Role {
        BTC_BUY(1, "BTC-USDT", Side.BUY, 101L, Side.BUY, 99L),
        BTC_SELL(1, "BTC-USDT", Side.SELL, 99L, Side.SELL, 101L),
        ETH_BUY(2, "ETH-USDT", Side.BUY, 21L, Side.BUY, 19L),
        ETH_SELL(2, "ETH-USDT", Side.SELL, 19L, Side.SELL, 21L);

        private final int symbolId;
        private final String symbol;
        private final Side takerSide;
        private final long takerPrice;
        private final Side makerSide;
        private final long makerPrice;

        Role(int symbolId, String symbol, Side takerSide, long takerPrice,
                Side makerSide, long makerPrice) {
            this.symbolId = symbolId;
            this.symbol = symbol;
            this.takerSide = takerSide;
            this.takerPrice = takerPrice;
            this.makerSide = makerSide;
            this.makerPrice = makerPrice;
        }

        int symbolId() {
            return symbolId;
        }

        String symbol() {
            return symbol;
        }

        Side takerSide() {
            return takerSide;
        }

        long takerPrice() {
            return takerPrice;
        }

        Side makerSide() {
            return makerSide;
        }

        long makerPrice() {
            return makerPrice;
        }
    }

    private record User(
            long id, String username, Role role, int roleIndex, int userIndex) {
    }

    private record BatchResponse(int requested, int accepted, int rejected, long trades) {
    }

    private record SenderResult(long[] latencies, int batches, int failedBatches, String error) {
    }

    private BatchTestLoadMain(Options options, HttpClient http) {
        this.options = options;
        this.http = http;
    }

    public static void main(String[] args) {
        Options options = options(args);
        System.out.printf(Locale.ROOT,
                "LOADTEST_BATCH_CONFIG rate=%d duration_s=%d per_user_rate=%d batch_size=%d "
                        + "btc_share=%.2f buy_share=%.2f admin=%s batch=%s:%d%n",
                options.rate(), options.durationSeconds(), options.perUserRate(),
                options.batchSize(), options.btcShare(), options.buyShare(),
                options.adminUrl(), options.host(), options.batchPort());
        try {
            boolean ok = new BatchTestLoadMain(
                    options, HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build())
                    .run();
            System.out.println("LOADTEST_BATCH_DONE status=" + (ok ? "OK" : "FAIL"));
            if (!ok) {
                System.exit(2);
            }
        } catch (Throwable t) {
            System.out.println("LOADTEST_BATCH_FAIL " + t);
            t.printStackTrace(System.out);
            System.exit(1);
        }
    }

    private boolean run() throws Exception {
        int users = options.rate() / options.perUserRate();
        int perRole = users / Role.values().length;
        long perUserOrders = (long) options.perUserRate() * options.durationSeconds();
        int batchesPerUser = (int) ((perUserOrders + options.batchSize() - 1L) / options.batchSize());
        long targetOrders = (long) options.rate() * options.durationSeconds();

        long btcBuyOrders = Math.round(options.rate() * options.btcShare()
                * options.buyShare() * options.durationSeconds());
        long btcSellOrders = Math.round(options.rate() * options.btcShare()
                * (1.0 - options.buyShare()) * options.durationSeconds());
        long ethBuyOrders = Math.round(options.rate() * (1.0 - options.btcShare())
                * options.buyShare() * options.durationSeconds());
        long ethSellOrders = Math.round(options.rate() * (1.0 - options.btcShare())
                * (1.0 - options.buyShare()) * options.durationSeconds());
        long btcMakerQty = Math.max(btcBuyOrders, btcSellOrders) + MAKER_BUFFER;
        long ethMakerQty = Math.max(ethBuyOrders, ethSellOrders) + MAKER_BUFFER;

        System.out.printf(Locale.ROOT,
                "LOADTEST_BATCH_PLAN rate=%d duration_s=%d users=%d per_role=%d per_user_rate=%d "
                        + "btc=%d btc_buy=%d btc_sell=%d eth=%d eth_buy=%d eth_sell=%d "
                        + "target_orders=%d per_user_orders=%d batches_per_user=%d%n",
                options.rate(), options.durationSeconds(), users, perRole,
                options.perUserRate(), Math.round(options.rate() * options.btcShare()),
                btcBuyOrders, btcSellOrders,
                Math.round(options.rate() * (1.0 - options.btcShare())),
                ethBuyOrders, ethSellOrders,
                targetOrders, perUserOrders, batchesPerUser);

        long stamp = System.currentTimeMillis();
        List<User> userList = new ArrayList<>(users);
        int userIndex = 0;
        for (Role role : Role.values()) {
            for (int roleIndex = 0; roleIndex < perRole; roleIndex++) {
                String username = "blt-" + role.name().toLowerCase(Locale.ROOT)
                        + "-" + roleIndex + "-" + stamp;
                User user = createUser(username, "Batch " + role + " " + roleIndex, role,
                        roleIndex, userIndex++);
                userList.add(user);
            }
        }

        long quoteBuffer = 2_000_000L;
        long baseBuffer = 200_000L;
        for (User user : userList) {
            boolean makerOwner = user.roleIndex() == 0;
            switch (user.role()) {
                case BTC_BUY -> deposit(user, "USDT",
                        perUserOrders * 101L
                                + (makerOwner ? btcMakerQty * 99L : 0L)
                                + quoteBuffer);
                case BTC_SELL -> deposit(user, "BTC",
                        perUserOrders + (makerOwner ? btcMakerQty : 0L) + baseBuffer);
                case ETH_BUY -> deposit(user, "USDT",
                        perUserOrders * 21L
                                + (makerOwner ? ethMakerQty * 19L : 0L)
                                + quoteBuffer);
                case ETH_SELL -> deposit(user, "ETH",
                        perUserOrders + (makerOwner ? ethMakerQty : 0L) + baseBuffer);
            }
        }

        Map<Role, User> makerOwners = new HashMap<>();
        for (User user : userList) {
            makerOwners.putIfAbsent(user.role(), user);
        }
        for (Role role : Role.values()) {
            User owner = makerOwners.get(role);
            long quantity = role.symbolId() == 1 ? btcMakerQty : ethMakerQty;
            BatchResponse response = postBatch(
                    owner, role, 1, role.makerSide(), role.makerPrice(), quantity);
            if (response.accepted() != 1) {
                throw new IllegalStateException("maker seed rejected: role=" + role
                        + " response=" + response);
            }
            System.out.printf(Locale.ROOT,
                    "LOADTEST_BATCH_MAKER role=%s userId=%d side=%s price=%d qty=%d%n",
                    role, owner.id(), role.makerSide(), role.makerPrice(), quantity);
        }

        AtomicLong requested = new AtomicLong();
        AtomicLong accepted = new AtomicLong();
        AtomicLong rejected = new AtomicLong();
        AtomicLong trades = new AtomicLong();
        AtomicLong batches = new AtomicLong();
        AtomicLong failedBatches = new AtomicLong();
        AtomicLongArray roleRequested = new AtomicLongArray(Role.values().length);
        AtomicLongArray roleAccepted = new AtomicLongArray(Role.values().length);
        AtomicReference<String> firstError = new AtomicReference<>();
        CountDownLatch ready = new CountDownLatch(users);
        CountDownLatch go = new CountDownLatch(1);
        AtomicLong startNanos = new AtomicLong();

        ExecutorService pool = Executors.newFixedThreadPool(users, runnable -> {
            Thread thread = new Thread(runnable, "batchtest-sender");
            thread.setDaemon(true);
            return thread;
        });
        List<Future<SenderResult>> futures = new ArrayList<>(users);
        long durationNanos = options.durationSeconds() * 1_000_000_000L;
        for (User user : userList) {
            futures.add(pool.submit(() -> sendUser(
                    user, perUserOrders, batchesPerUser, durationNanos, startNanos, ready, go,
                    requested, accepted, rejected, trades, batches, failedBatches,
                    roleRequested, roleAccepted, firstError)));
        }

        if (!ready.await(60, TimeUnit.SECONDS)) {
            pool.shutdownNow();
            throw new IllegalStateException("senders not ready within 60s");
        }
        long start = System.nanoTime();
        startNanos.set(start);
        go.countDown();
        System.out.printf(Locale.ROOT, "LOADTEST_BATCH_START target_orders=%d%n", targetOrders);

        Map<String, Long> queueMax = new ConcurrentHashMap<>();
        AtomicReference<String> queueError = new AtomicReference<>();
        ScheduledExecutorService queueSampler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "queue-sampler");
            thread.setDaemon(true);
            return thread;
        });
        queueSampler.scheduleAtFixedRate(
                () -> sampleQueues(start, queueMax, queueError), 0, 2, TimeUnit.SECONDS);

        for (int elapsed = 10; elapsed <= options.durationSeconds(); elapsed += 10) {
            Thread.sleep(10_000L);
            long done = elapsed * 1_000_000_000L;
            double seconds = (System.nanoTime() - start) / 1_000_000_000.0;
            System.out.printf(Locale.ROOT,
                    "LOADTEST_BATCH_PROGRESS elapsed_s=%.1f requested=%d accepted=%d "
                            + "rejected=%d trades=%d achieved=%.0f batches=%d failed_batches=%d%n",
                    seconds, requested.get(), accepted.get(), rejected.get(), trades.get(),
                    seconds > 0 ? accepted.get() / seconds : 0.0,
                    batches.get(), failedBatches.get());
        }

        List<SenderResult> results = new ArrayList<>(futures.size());
        for (Future<SenderResult> future : futures) {
            try {
                results.add(future.get(options.durationSeconds() + 180L, TimeUnit.SECONDS));
            } catch (Exception e) {
                firstError.compareAndSet(null, "sender join failed: " + e);
                results.add(new SenderResult(new long[0], 0, 1, e.toString()));
            }
        }
        pool.shutdownNow();
        queueSampler.shutdownNow();
        long end = System.nanoTime();

        long[] batchLatencies = results.stream()
                .flatMapToLong(result -> Arrays.stream(result.latencies()).limit(result.batches()))
                .toArray();
        double elapsedSeconds = Math.max((end - start) / 1_000_000_000.0,
                options.durationSeconds());
        double achievedRate = accepted.get() / elapsedSeconds;
        printLatency("batch_http", batchLatencies);
        System.out.printf(Locale.ROOT,
                "LOADTEST_BATCH_RESULT target=%d requested=%d accepted=%d rejected=%d trades=%d "
                        + "elapsed_s=%.3f achieved_rate=%.0f batches=%d failed_batches=%d%n",
                targetOrders, requested.get(), accepted.get(), rejected.get(), trades.get(),
                (end - start) / 1_000_000_000.0, achievedRate,
                batches.get(), failedBatches.get());
        for (Role role : Role.values()) {
            long roleReq = roleRequested.get(role.ordinal());
            long roleAcc = roleAccepted.get(role.ordinal());
            System.out.printf(Locale.ROOT,
                    "LOADTEST_BATCH_ROLE role=%s requested=%d accepted=%d achieved=%.0f%n",
                    role, roleReq, roleAcc, elapsedSeconds > 0 ? roleAcc / elapsedSeconds : 0.0);
        }
        if (firstError.get() != null) {
            System.out.println("LOADTEST_BATCH_FIRST_ERROR " + firstError.get());
        }
        if (queueError.get() != null) {
            System.out.println("LOADTEST_QUEUE_ERROR " + queueError.get());
        }
        queueMax.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> System.out.printf(Locale.ROOT,
                        "LOADTEST_QUEUE_MAX queue=%s max=%d%n", entry.getKey(), entry.getValue()));
        long allowedShortfall = Math.max(1_000L, targetOrders / 1_000L);
        boolean ok = failedBatches.get() == 0L
                && rejected.get() == 0L
                && accepted.get() >= targetOrders - allowedShortfall;
        System.out.printf(Locale.ROOT,
                "LOADTEST_BATCH_VERDICT target=%d accepted=%d achieved_rate=%.0f "
                        + "success_ratio=%.4f rejected=%d failed_batches=%d%n",
                targetOrders, accepted.get(), achievedRate,
                targetOrders == 0 ? 0.0 : (double) accepted.get() / targetOrders,
                rejected.get(), failedBatches.get());
        return ok;
    }

    private void sampleQueues(long startNanos, Map<String, Long> queueMax,
            AtomicReference<String> queueError) {
        long elapsedNanos = System.nanoTime() - startNanos;
        String[] names;
        int[] ports;
        if (options.singleQueueRegistry()) {
            // 单体：所有服务共享同一个进程级 QueueMetricsRegistry，任取一个 /queues 即可。
            names = new String[] {"monolith"};
            ports = new int[] {9101};
        } else {
            names = new String[] {"wal", "gateway", "order", "account"};
            ports = new int[] {9104, 9101, 9102, 9103};
        }
        Pattern entryPattern = Pattern.compile("\"name\":\"([^\"]+)\",\"size\":(-?\\d+)");
        for (int i = 0; i < names.length; i++) {
            try {
                HttpRequest request = HttpRequest.newBuilder(
                                URI.create("http://" + options.host() + ":" + ports[i] + "/queues"))
                        .timeout(Duration.ofSeconds(2))
                        .GET()
                        .build();
                HttpResponse<String> response = http.send(
                        request, HttpResponse.BodyHandlers.ofString());
                String body = response.body();
                System.out.printf(Locale.ROOT,
                        "LOADTEST_QUEUE elapsed_s=%.1f source=%s http=%d body=%s%n",
                        elapsedNanos / 1_000_000_000.0, names[i], response.statusCode(), body);
                Matcher matcher = entryPattern.matcher(body);
                while (matcher.find()) {
                    String key = names[i] + "/" + matcher.group(1);
                    long size = Long.parseLong(matcher.group(2));
                    queueMax.merge(key, size, Math::max);
                }
            } catch (Exception e) {
                queueError.compareAndSet(null, names[i] + " " + e);
                System.out.printf(Locale.ROOT,
                        "LOADTEST_QUEUE elapsed_s=%.1f source=%s error=%s%n",
                        elapsedNanos / 1_000_000_000.0, names[i], e);
            }
        }
    }

    private SenderResult sendUser(
            User user,
            long perUserOrders,
            int batchesPerUser,
            long durationNanos,
            AtomicLong startNanos,
            CountDownLatch ready,
            CountDownLatch go,
            AtomicLong requested,
            AtomicLong accepted,
            AtomicLong rejected,
            AtomicLong trades,
            AtomicLong batches,
            AtomicLong failedBatches,
            AtomicLongArray roleRequested,
            AtomicLongArray roleAccepted,
            AtomicReference<String> firstError) {
        long[] latencies = new long[batchesPerUser];
        int localBatches = 0;
        boolean readyCounted = false;
        try {
            ready.countDown();
            readyCounted = true;
            if (!go.await(60, TimeUnit.SECONDS)) {
                return new SenderResult(latencies, 0, 0, "start latch timeout");
            }
            long start = startNanos.get();
            long deadline = start + durationNanos;
            for (int batch = 0; batch < batchesPerUser; batch++) {
                long due = start
                        + (long) batch * options.batchSize() * 1_000_000_000L
                        / options.perUserRate();
                if (!awaitUntil(due, deadline)) {
                    break;
                }
                long remaining = perUserOrders - (long) batch * options.batchSize();
                int orders = (int) Math.min(options.batchSize(), remaining);
                if (orders <= 0) {
                    break;
                }
                long t0 = System.nanoTime();
                BatchResponse response = postBatch(
                        user, user.role(), orders, user.role().takerSide(),
                        user.role().takerPrice(), QUANTITY);
                long t1 = System.nanoTime();
                latencies[localBatches++] = t1 - t0;
                requested.addAndGet(response.requested());
                accepted.addAndGet(response.accepted());
                rejected.addAndGet(response.rejected());
                trades.addAndGet(response.trades());
                roleRequested.addAndGet(user.role().ordinal(), response.requested());
                roleAccepted.addAndGet(user.role().ordinal(), response.accepted());
                batches.incrementAndGet();
            }
            return new SenderResult(latencies, localBatches, 0, null);
        } catch (Exception e) {
            failedBatches.incrementAndGet();
            firstError.compareAndSet(null, "user=" + user.username() + " " + e);
            return new SenderResult(latencies, localBatches, 1, e.toString());
        } finally {
            if (!readyCounted) {
                ready.countDown();
            }
        }
    }

    private BatchResponse postBatch(
            User user, Role role, int orders, Side side, long price, long quantity)
            throws Exception {
        String query = "orders=" + orders
                + "&userId=" + user.id()
                + "&symbol=" + URLEncoder.encode(role.symbol(), StandardCharsets.UTF_8)
                + "&side=" + side.name()
                + "&price=" + price
                + "&quantity=" + quantity
                + "&clientOrderIdPrefix=" + URLEncoder.encode(
                        "blt-" + role.name().toLowerCase(Locale.ROOT) + "-", StandardCharsets.UTF_8);
        URI uri = URI.create("http://" + options.host() + ":" + options.batchPort()
                + "/batchTest?" + query);
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofSeconds(180))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            throw new IllegalStateException(
                    "POST /batchTest -> HTTP " + response.statusCode() + " " + response.body());
        }
        String body = response.body();
        return new BatchResponse(
                (int) jsonLong(body, "requested"),
                (int) jsonLong(body, "accepted"),
                (int) jsonLong(body, "rejected"),
                jsonLong(body, "trades"));
    }

    private User createUser(
            String username, String displayName, Role role, int roleIndex, int userIndex)
            throws Exception {
        String body = postJson(options.adminUrl() + "/api/admin/users", String.format(
                "{\"username\":\"%s\",\"password\":\"%s\",\"displayName\":\"%s\"}",
                username, PASSWORD, displayName));
        User user = new User(
                jsonLong(body, "id"), username,
                role, roleIndex, userIndex);
        System.out.printf(Locale.ROOT,
                "LOADTEST_BATCH_USER role=%s index=%d id=%d username=%s%n",
                role, userIndex, user.id(), username);
        return user;
    }

    private void deposit(User user, String account, long amount) throws Exception {
        int accountId = MarketRegistry.load().accountId(account);
        if (accountId < 0) {
            throw new IllegalStateException("unknown account: " + account);
        }
        String body = postJson(options.adminUrl() + "/api/admin/users/" + user.id() + "/deposit",
                String.format("{\"accountId\":%d,\"amount\":%d}", accountId, amount));
        String status = jsonString(body, "status");
        if (!"APPLIED".equals(status)) {
            throw new IllegalStateException("deposit failed for " + user.username()
                    + ": " + status + " " + body);
        }
        System.out.printf(Locale.ROOT,
                "LOADTEST_BATCH_DEPOSIT userId=%d role=%s accountId=%d amount=%d availableAfter=%d%n",
                user.id(), user.role(), accountId, amount, jsonLong(body, "availableAfter"));
    }

    private String postJson(String url, String json) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(30))
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            throw new IllegalStateException(
                    "POST " + url + " -> HTTP " + response.statusCode() + " " + response.body());
        }
        return response.body();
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

    private static void printLatency(String path, long[] nanos) {
        if (nanos.length == 0) {
            System.out.printf(Locale.ROOT, "LOADTEST_BATCH_LATENCY path=%s n=0%n", path);
            return;
        }
        double[] millis = new double[nanos.length];
        long total = 0L;
        for (int i = 0; i < nanos.length; i++) {
            millis[i] = nanos[i] / 1_000_000.0;
            total += nanos[i];
        }
        Arrays.sort(millis);
        System.out.printf(Locale.ROOT,
                "LOADTEST_BATCH_LATENCY path=%s n=%d p50_ms=%.2f p90_ms=%.2f p99_ms=%.2f "
                        + "p999_ms=%.2f mean_ms=%.2f max_ms=%.2f%n",
                path, millis.length,
                percentile(millis, 50), percentile(millis, 90), percentile(millis, 99),
                percentile(millis, 99.9), total / 1_000_000.0 / millis.length,
                millis[millis.length - 1]);
    }

    private static double percentile(double[] sorted, double percentile) {
        int index = (int) Math.ceil(percentile / 100.0 * sorted.length) - 1;
        index = Math.max(0, Math.min(sorted.length - 1, index));
        return sorted[index];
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
        int batchPort = intArg(raw, "batch-port", 9105);
        int rate = intArg(raw, "rate", file.batchTestRate());
        int duration = intArg(raw, "duration", file.batchTestDurationSeconds());
        int perUserRate = intArg(raw, "per-user-rate", file.batchTestPerUserRate());
        int batchSize = intArg(raw, "batch-size", file.batchTestBatchSize());
        double btcShare = doubleArg(raw, "btc-share", file.batchTestBtcShare());
        double buyShare = doubleArg(raw, "buy-share", file.batchTestBuyShare());
        String queueMode = raw.getOrDefault("queue-mode", "services");
        if (!"services".equals(queueMode) && !"monolith".equals(queueMode)) {
            throw new IllegalArgumentException("queue-mode must be services or monolith");
        }
        boolean singleQueueRegistry = "monolith".equals(queueMode);
        if (rate <= 0 || duration <= 0 || perUserRate <= 0 || batchSize <= 0) {
            throw new IllegalArgumentException("rate/duration/per-user-rate/batch-size must be > 0");
        }
        if (rate % perUserRate != 0) {
            throw new IllegalArgumentException("rate must be divisible by per-user-rate");
        }
        int users = rate / perUserRate;
        if (users % Role.values().length != 0) {
            throw new IllegalArgumentException("users=" + users + " must be divisible by 4");
        }
        if (btcShare <= 0.0 || btcShare >= 1.0 || buyShare <= 0.0 || buyShare >= 1.0) {
            throw new IllegalArgumentException("btc-share/buy-share must be in (0,1)");
        }
        int perRole = users / Role.values().length;
        double btcBuyPerUser = rate * btcShare * buyShare / perRole;
        if (Math.abs(btcBuyPerUser - perUserRate) > 1e-6) {
            throw new IllegalArgumentException(
                    "distribution mismatch: BTC buy per user=" + btcBuyPerUser
                            + ", expected " + perUserRate);
        }
        return new Options(admin, host, batchPort, rate, duration, perUserRate, batchSize,
                btcShare, buyShare, singleQueueRegistry);
    }

    private static int intArg(Map<String, String> raw, String name, int defaultValue) {
        String value = raw.get(name);
        return value == null ? defaultValue : Integer.parseInt(value);
    }

    private static long longArg(Map<String, String> raw, String name, long defaultValue) {
        String value = raw.get(name);
        return value == null ? defaultValue : Long.parseLong(value);
    }

    private static double doubleArg(Map<String, String> raw, String name, double defaultValue) {
        String value = raw.get(name);
        return value == null ? defaultValue : Double.parseDouble(value);
    }
}
