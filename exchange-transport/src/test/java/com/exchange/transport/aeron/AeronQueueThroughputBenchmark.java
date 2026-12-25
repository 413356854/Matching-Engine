package com.exchange.transport.aeron;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.rpc.OrderIngressCodec;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import io.aeron.logbuffer.FragmentHandler;
import io.aeron.logbuffer.Header;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 独立 Aeron 队列吞吐量基准（不是 JUnit 用例，不会在 {@code mvn test} 中执行）。
 *
 * <p>测试口径：固定传输 {@code 10,000,000} 笔下单记录，分到 n 个 {@code aeron:ipc}
 * Stream（{@code 1000 + slot}，与 Order Slot 入口队列一致），n = 1/2/4/8/16/32。
 * 每个队列独占：</p>
 * <ul>
 *   <li>1 个 Publisher 线程 + 1 个 Publication；</li>
 *   <li>1 个 Subscriber 线程 + 1 个 Subscription。</li>
 * </ul>
 *
 * <p>支持两种报文模式：</p>
 * <ul>
 *   <li><b>单条模式</b>（默认，{@code --batch-size=0}）：每条消息是 1 笔下单入口帧
 *       {@link OrderIngressCodec#encodeNewOrder(long, OrderRequest)}，共 10,000,000 条消息；</li>
 *   <li><b>批次模式</b>（{@code --batch-size=1000}）：每 1,000 笔记录装入一个
 *       {@link BatchRecord}，每个 BatchRecord 编码为一条 Aeron 消息，共 10,000 个批次包。
 *       批次帧为 {@code int32 count + count × NEW_ORDER 帧}，默认每包 75,004 B。</li>
 * </ul>
 *
 * <p>下单参数：{@code userId=100051, symbolId=1 (BTC-USDT), side=SELL(1),
 * orderType=LIMIT(0), price=1000000, quantity=1, clientOrderId="batch-"+orderId}。</p>
 *
 * <p>报文在计时前预编码为模板（单条模式每队列 256 个，批次模式每队列 8 个），计时区间只包含
 * Aeron offer 与 poll，不含参数编码、BatchRecord 组装/编码、MediaDriver 启动、建立连接和
 * 线程创建。总耗时按“同步放行后，全部 Publisher 发送完成且全部 Subscriber 收到全部字节”的
 * 墙钟时间统计；批次模式还会核对收到的 fragment 数，因为 75,004 B 的消息在默认 IPC
 * MTU 下会被 Aeron 自动拆成 55 个 fragment。</p>
 *
 * <p>预热：每个 n 在独立 MediaDriver 上先跑 {@code --warmup-orders}，预热不计入结果。
 * 未显式指定时，单条模式默认预热 1,000,000 单，批次模式默认预热一整轮
 * （与计量轮相同的总单数/批次数），以避免批次报文数减少 1000 倍后 JIT 未热身。
 * 生产/消费两端各用一个 Aeron client、共享同一个内嵌 MediaDriver，模拟 Gateway 与 Order
 * 两个进程各自访问同一个 driver；Aeron client conductor、生产线程和消费线程统一使用
 * {@code SleepingIdleStrategy(100)}，不再提供 idle 策略选择参数。</p>
 */
public final class AeronQueueThroughputBenchmark {

    private static final String CHANNEL = "aeron:ipc";
    private static final String[] DEFAULT_SLOT_COUNTS = {"1", "2", "4", "8", "16", "32"};
    private static final long DEFAULT_TOTAL_ORDERS = 10_000_000L;
    private static final long DEFAULT_SINGLE_WARMUP_ORDERS = 1_000_000L;
    private static final int DEFAULT_STREAM_BASE = 1_000;
    private static final int DEFAULT_FRAGMENT_LIMIT = 256;
    private static final int SINGLE_TEMPLATES = 256;
    private static final int BATCH_TEMPLATES = 8;
    private static final int BATCH_HEADER_BYTES = Integer.BYTES;
    private static final long CONNECT_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(30L);
    private static final long READY_TIMEOUT_SECONDS = 60L;
    private static final long THREAD_JOIN_TIMEOUT_SECONDS = 10L;

    // 下单接口参数：与 README 的 POST /batchTest 示例保持一致。
    private static final long ACCOUNT_ID = 100_051L;
    private static final int SYMBOL_ID = 1;
    private static final byte SIDE_SELL = 1;
    private static final byte ORDER_TYPE_LIMIT = 0;
    private static final long PRICE = 1_000_000L;
    private static final long QUANTITY = 1L;
    private static final String CLIENT_ORDER_ID_PREFIX = "batch-";

    private static final FragmentHandler NOOP_FRAGMENT_HANDLER =
            (buffer, offset, length, header) -> {
            };

    private static final String IDLE_STRATEGY_LABEL = "sleeping-100ns";

    private record Options(
            List<Integer> slotCounts,
            long totalOrders,
            long warmupOrders,
            int batchSize,
            int streamBase,
            int fragmentLimit,
            long timeoutSeconds,
            long orderIdBase,
            Path root) {

        static Options parse(String[] args) {
            List<Integer> slots = new ArrayList<>();
            for (String raw : DEFAULT_SLOT_COUNTS) {
                slots.add(Integer.parseInt(raw));
            }
            long totalOrders = DEFAULT_TOTAL_ORDERS;
            long warmupOrders = 0L;
            boolean warmupSpecified = false;
            int batchSize = 0;
            int streamBase = DEFAULT_STREAM_BASE;
            int fragmentLimit = DEFAULT_FRAGMENT_LIMIT;
            long timeoutSeconds = 600L;
            long orderIdBase = -1L;
            Path root = Path.of("data", "aeron-queue-bench");

            for (String arg : args) {
                if (arg.startsWith("--slots=")) {
                    slots = parseSlotCounts(arg.substring("--slots=".length()));
                } else if (arg.startsWith("--total-orders=")) {
                    totalOrders = Long.parseLong(arg.substring("--total-orders=".length()));
                } else if (arg.startsWith("--warmup-orders=")) {
                    warmupOrders = Long.parseLong(arg.substring("--warmup-orders=".length()));
                    warmupSpecified = true;
                } else if (arg.startsWith("--batch-size=")) {
                    batchSize = Integer.parseInt(arg.substring("--batch-size=".length()));
                } else if (arg.startsWith("--stream-base=")) {
                    streamBase = Integer.parseInt(arg.substring("--stream-base=".length()));
                } else if (arg.startsWith("--fragment-limit=")) {
                    fragmentLimit = Integer.parseInt(arg.substring("--fragment-limit=".length()));
                } else if (arg.startsWith("--timeout-seconds=")) {
                    timeoutSeconds = Long.parseLong(arg.substring("--timeout-seconds=".length()));
                } else if (arg.startsWith("--order-id-base=")) {
                    orderIdBase = Long.parseLong(arg.substring("--order-id-base=".length()));
                } else if (arg.startsWith("--dir=")) {
                    root = Path.of(arg.substring("--dir=".length()));
                } else {
                    throw new IllegalArgumentException("unknown argument: " + arg);
                }
            }

            if (slots.isEmpty()) {
                throw new IllegalArgumentException("at least one slot count is required");
            }
            Set<Integer> uniqueSlots = new LinkedHashSet<>();
            for (int n : slots) {
                if (n <= 0) {
                    throw new IllegalArgumentException("slot counts must be > 0");
                }
                if (!uniqueSlots.add(n)) {
                    throw new IllegalArgumentException("duplicate slot count: " + n);
                }
            }
            if (totalOrders <= 0L) {
                throw new IllegalArgumentException("total-orders must be > 0: " + totalOrders);
            }
            if (batchSize < 0) {
                throw new IllegalArgumentException("batch-size must be >= 0: " + batchSize);
            }
            if (streamBase <= 0) {
                throw new IllegalArgumentException("stream-base must be > 0");
            }
            if (fragmentLimit <= 0) {
                throw new IllegalArgumentException("fragment-limit must be > 0");
            }
            if (timeoutSeconds <= 0L) {
                throw new IllegalArgumentException("timeout-seconds must be > 0");
            }

            if (!warmupSpecified) {
                warmupOrders = batchSize > 0 ? totalOrders : DEFAULT_SINGLE_WARMUP_ORDERS;
            }
            if (warmupOrders < 0L) {
                throw new IllegalArgumentException("warmup-orders must be >= 0: " + warmupOrders);
            }
            if (batchSize > 0) {
                if (totalOrders % batchSize != 0L) {
                    throw new IllegalArgumentException(
                            "total-orders must be divisible by batch-size " + batchSize
                                    + ": " + totalOrders);
                }
                long totalBatches = totalOrders / batchSize;
                if (totalBatches <= 0L) {
                    throw new IllegalArgumentException("batch count must be > 0");
                }
                if (warmupOrders % batchSize != 0L) {
                    throw new IllegalArgumentException(
                            "warmup-orders must be divisible by batch-size " + batchSize
                                    + ": " + warmupOrders);
                }
                long warmupBatches = warmupOrders / batchSize;
                for (int n : uniqueSlots) {
                    if (totalBatches < n) {
                        throw new IllegalArgumentException(
                                "total batches " + totalBatches + " must be >= slot count " + n);
                    }
                    if (warmupOrders > 0L && warmupBatches < n) {
                        throw new IllegalArgumentException(
                                "warmup batches " + warmupBatches
                                        + " must be >= slot count " + n);
                    }
                }
                if ((BATCH_TEMPLATES & (BATCH_TEMPLATES - 1)) != 0) {
                    throw new IllegalStateException("BATCH_TEMPLATES must be a power of two");
                }
            } else {
                for (int n : uniqueSlots) {
                    if (totalOrders % n != 0L || totalOrders / n <= 0L) {
                        throw new IllegalArgumentException(
                                "total-orders must be > 0 and divisible by " + n + ": "
                                        + totalOrders);
                    }
                    if (warmupOrders > 0L
                            && (warmupOrders % n != 0L || warmupOrders / n <= 0L)) {
                        throw new IllegalArgumentException(
                                "warmup-orders must be divisible by " + n + ": " + warmupOrders);
                    }
                }
                if ((SINGLE_TEMPLATES & (SINGLE_TEMPLATES - 1)) != 0) {
                    throw new IllegalStateException("SINGLE_TEMPLATES must be a power of two");
                }
            }

            if (orderIdBase <= 0L) {
                // 与 GatewayBatchTester 默认值同一量级，保持 12 位 orderId / 75 B 入口帧。
                orderIdBase = 100_000_000_000L
                        + (System.currentTimeMillis() % 100_000_000L) * 1_000L;
            }
            if (orderIdBase <= 0L || orderIdBase > Long.MAX_VALUE - totalOrders) {
                throw new IllegalArgumentException("order-id-base out of range: " + orderIdBase);
            }
            return new Options(
                    List.copyOf(uniqueSlots), totalOrders, warmupOrders, batchSize, streamBase,
                    fragmentLimit, timeoutSeconds, orderIdBase, root);
        }

        private static List<Integer> parseSlotCounts(String raw) {
            List<Integer> result = new ArrayList<>();
            for (String part : raw.split(",")) {
                String trimmed = part.trim();
                if (!trimmed.isEmpty()) {
                    result.add(Integer.parseInt(trimmed));
                }
            }
            return result;
        }
    }

    private enum Phase {
        WARMUP,
        MEASURE
    }

    /**
     * 一个阶段（预热或计量）的队列工作分配与预编码报文。
     *
     * <p>{@code messagesPerQueue} 是每个队列要 offer 的 Aeron 消息数：
     * 单条模式等于订单数，批次模式等于 BatchRecord 包数。批次模式下若总包数不能被
     * 队列数整除，前 {@code totalBatches % queues} 个队列各多分 1 个完整 BatchRecord，
     * 因此每队列订单数最多相差一个批次包（默认 1,000 单）。</p>
     */
    private record Workload(
            int queues,
            long totalOrders,
            int batchSize,
            long[] messagesPerQueue,
            int messageBytes,
            int templatesPerQueue,
            UnsafeBuffer[][] payloads) {

        boolean batched() {
            return batchSize > 0;
        }

        long ordersPerMessage() {
            return batchSize > 0 ? batchSize : 1L;
        }

        long totalMessages() {
            long total = 0L;
            for (long count : messagesPerQueue) {
                total += count;
            }
            return total;
        }

        long totalBytes() {
            return totalMessages() * messageBytes;
        }

        long minMessagesPerQueue() {
            long min = Long.MAX_VALUE;
            for (long count : messagesPerQueue) {
                min = Math.min(min, count);
            }
            return min;
        }

        long maxMessagesPerQueue() {
            long max = Long.MIN_VALUE;
            for (long count : messagesPerQueue) {
                max = Math.max(max, count);
            }
            return max;
        }

        long minOrdersPerQueue() {
            return minMessagesPerQueue() * ordersPerMessage();
        }

        long maxOrdersPerQueue() {
            return maxMessagesPerQueue() * ordersPerMessage();
        }
    }

    private record PhaseResult(
            Phase phase,
            int queues,
            long totalOrders,
            int batchSize,
            long minMessagesPerQueue,
            long maxMessagesPerQueue,
            long minOrdersPerQueue,
            long maxOrdersPerQueue,
            long totalMessages,
            int messageBytes,
            long totalBytes,
            long totalFragments,
            long expectedFragments,
            int maxPayloadBytes,
            long wallNanos,
            long allSentNanos,
            long backpressureAttempts,
            int termBufferLength) {

        boolean batched() {
            return batchSize > 0;
        }
    }

    private static final class ByteCountingHandler implements FragmentHandler {
        private long bytes;

        @Override
        public void onFragment(DirectBuffer buffer, int offset, int length, Header header) {
            bytes += length;
        }
    }

    public static void main(String[] args) throws Exception {
        Options options = Options.parse(args);
        boolean batchMode = options.batchSize() > 0;
        Files.createDirectories(options.root());
        Path runDir = createRunDirectory(options.root());

        System.out.printf(Locale.ROOT,
                "BENCH_CONFIG java=%s vendor=%s os=%s processors=%d total_orders=%d "
                        + "warmup_orders=%d batch_size=%d templates_per_queue=%d slots=%s "
                        + "channel=%s stream_base=%d fragment_limit=%d idle=%s dir=%s "
                        + "run_dir=%s%n",
                System.getProperty("java.version"), System.getProperty("java.vendor"),
                System.getProperty("os.name") + " " + System.getProperty("os.version"),
                Runtime.getRuntime().availableProcessors(), options.totalOrders(),
                options.warmupOrders(), options.batchSize(),
                batchMode ? BATCH_TEMPLATES : SINGLE_TEMPLATES,
                options.slotCounts(), CHANNEL, options.streamBase(),
                options.fragmentLimit(), IDLE_STRATEGY_LABEL,
                options.root().toAbsolutePath(), runDir.toAbsolutePath());
        System.out.printf(Locale.ROOT,
                "BENCH_ORDER_PARAMS user_id=%d symbol_id=%d side=SELL(1) order_type=LIMIT(0) "
                        + "price=%d quantity=%d client_order_id_prefix=%s order_id_base=%d "
                        + "codec=OrderIngressCodec.encodeNewOrder%n",
                ACCOUNT_ID, SYMBOL_ID, PRICE, QUANTITY, CLIENT_ORDER_ID_PREFIX,
                options.orderIdBase());
        if (batchMode) {
            System.out.printf(Locale.ROOT,
                    "BENCH_BATCH_SPEC record=BatchRecord orders_per_packet=%d "
                            + "framing=int32_count+concatenated_NEW_ORDER_frames "
                            + "total_batches=%d warmup_batches=%d templates_per_queue=%d%n",
                    options.batchSize(), options.totalOrders() / options.batchSize(),
                    options.warmupOrders() / options.batchSize(), BATCH_TEMPLATES);
        }
        System.out.printf(Locale.ROOT,
                "BENCH_JVM args=%s%n",
                String.join(" ", ManagementFactory.getRuntimeMXBean().getInputArguments()));
        System.out.println(
                "BENCH_TOPOLOGY each queue = 1 producer thread + 1 publisher + "
                        + "1 subscriber thread + 1 subscription; 1 Aeron client per side; "
                        + "1 embedded MediaDriver per phase");
        if (batchMode) {
            System.out.println(
                    "BENCH_BATCH_TOPOLOGY one Aeron message = one BatchRecord; "
                            + "whole BatchRecords are distributed over queues; "
                            + "when batch count is not divisible by queue count, "
                            + "the first (batch count mod queue count) queues get one extra packet");
        }

        String warmupPrefix = batchMode ? "BENCH_BATCH_WARMUP" : "BENCH_WARMUP";
        String resultPrefix = batchMode ? "BENCH_BATCH_RESULT" : "BENCH_RESULT";
        List<PhaseResult> results = new ArrayList<>();
        long benchmarkStart = System.nanoTime();
        try {
            for (int queues : options.slotCounts()) {
                if (options.warmupOrders() > 0L) {
                    PhaseResult warmup = runPhase(
                            options, Phase.WARMUP, queues, options.warmupOrders(), runDir);
                    printResult(warmupPrefix, warmup);
                }
                PhaseResult measured = runPhase(
                        options, Phase.MEASURE, queues, options.totalOrders(), runDir);
                results.add(measured);
                printResult(resultPrefix, measured);
            }
            printSummary(results, options);
        } finally {
            System.out.printf(Locale.ROOT, "BENCH_DONE total_elapsed_ms=%.1f%n",
                    (System.nanoTime() - benchmarkStart) / 1_000_000.0);
            deleteIfEmpty(runDir);
        }
    }

    private static PhaseResult runPhase(
            Options options, Phase phase, int queues, long totalOrders, Path runDir)
            throws Exception {
        Workload workload = buildWorkload(options, queues, totalOrders);
        if (Math.multiplyExact(workload.totalMessages(), workload.ordersPerMessage())
                != totalOrders) {
            throw new IllegalStateException("workload order count mismatch");
        }
        long[] messagesPerQueue = workload.messagesPerQueue();
        int messageBytes = workload.messageBytes();

        String phaseLabel = phase.name().toLowerCase(Locale.ROOT);
        Path aeronDir = runDir.resolve(phaseLabel + "-" + queues + "q");
        Files.createDirectories(aeronDir);
        String aeronDirName = aeronDir.toAbsolutePath().toString();

        MediaDriver driver = null;
        Aeron producerAeron = null;
        Aeron consumerAeron = null;
        Publication[] publications = new Publication[queues];
        Subscription[] subscriptions = new Subscription[queues];
        Thread[] threads = new Thread[queues * 2];
        try {
            driver = MediaDriver.launch(new MediaDriver.Context()
                    .aeronDirectoryName(aeronDirName)
                    .dirDeleteOnStart(true)
                    .dirDeleteOnShutdown(true)
                    .warnIfDirectoryExists(false));
            producerAeron = Aeron.connect(new Aeron.Context()
                    .aeronDirectoryName(aeronDirName)
                    .idleStrategy(AeronIdleStrategies.create()));
            consumerAeron = Aeron.connect(new Aeron.Context()
                    .aeronDirectoryName(aeronDirName)
                    .idleStrategy(AeronIdleStrategies.create()));

            for (int queue = 0; queue < queues; queue++) {
                int streamId = options.streamBase() + queue;
                subscriptions[queue] = consumerAeron.addSubscription(CHANNEL, streamId);
            }
            for (int queue = 0; queue < queues; queue++) {
                int streamId = options.streamBase() + queue;
                publications[queue] = producerAeron.addPublication(CHANNEL, streamId);
            }
            awaitConnected(publications, subscriptions);
            int termBufferLength = publications[0].termBufferLength();
            int maxPayloadBytes = publications[0].maxPayloadLength();
            for (Publication publication : publications) {
                if (publication.termBufferLength() != termBufferLength) {
                    throw new IllegalStateException("term buffer length differs across queues");
                }
                if (publication.maxPayloadLength() != maxPayloadBytes) {
                    throw new IllegalStateException(
                            "max payload length differs across queues");
                }
            }
            if (!workload.batched() && messageBytes > maxPayloadBytes) {
                throw new IllegalStateException(
                        "single-record benchmark requires unfragmented messages: messageBytes="
                                + messageBytes + " maxPayloadBytes=" + maxPayloadBytes);
            }
            int fragmentsPerMessage =
                    Math.max(1, (messageBytes + maxPayloadBytes - 1) / maxPayloadBytes);
            long expectedFragments = Math.multiplyExact(
                    workload.totalMessages(), (long) fragmentsPerMessage);

            long[] offered = new long[queues];
            long[] receivedPrimary = new long[queues];
            long[] receivedFragments = new long[queues];
            long[] backpressure = new long[queues];
            long[] sentFinishNanos = new long[queues];
            long[] receivedFinishNanos = new long[queues];
            CountDownLatch ready = new CountDownLatch(queues * 2);
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(queues * 2);
            AtomicBoolean abort = new AtomicBoolean();
            AtomicReference<Throwable> failure = new AtomicReference<>();

            for (int queue = 0; queue < queues; queue++) {
                final int q = queue;
                final long queueMessages = messagesPerQueue[q];
                final UnsafeBuffer[] queuePayloads = workload.payloads()[q];
                threads[q] = new Thread(
                        () -> producerLoop(
                                q, publications[q], queuePayloads, messageBytes, queueMessages,
                                workload.templatesPerQueue() - 1,
                                offered, backpressure, sentFinishNanos,
                                ready, start, done, abort, failure,
                                AeronIdleStrategies.create()),
                        "aeron-producer-" + q);
                if (workload.batched()) {
                    final long expectedBytes =
                            Math.multiplyExact(queueMessages, (long) messageBytes);
                    final long expectedQueueFragments =
                            Math.multiplyExact(queueMessages, (long) fragmentsPerMessage);
                    threads[queues + q] = new Thread(
                            () -> consumerBatchLoop(
                                    q, subscriptions[q], expectedBytes, expectedQueueFragments,
                                    receivedPrimary, receivedFragments, receivedFinishNanos,
                                    ready, start, done, abort, failure,
                                    AeronIdleStrategies.create(), options.fragmentLimit()),
                            "aeron-subscriber-" + q);
                } else {
                    threads[queues + q] = new Thread(
                            () -> consumerLoop(
                                    q, subscriptions[q], queueMessages,
                                    receivedPrimary, receivedFinishNanos,
                                    ready, start, done, abort, failure,
                                    AeronIdleStrategies.create(), options.fragmentLimit()),
                            "aeron-subscriber-" + q);
                }
                threads[q].setDaemon(true);
                threads[queues + q].setDaemon(true);
            }
            for (Thread thread : threads) {
                thread.start();
            }

            boolean readyOk = ready.await(READY_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            long startedAtNanos = System.nanoTime();
            if (readyOk) {
                start.countDown();
            } else {
                abort.set(true);
                start.countDown();
            }
            boolean finished = readyOk && done.await(options.timeoutSeconds(), TimeUnit.SECONDS);
            if (!finished) {
                abort.set(true);
                done.await(THREAD_JOIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            for (Thread thread : threads) {
                thread.join(TimeUnit.SECONDS.toMillis(THREAD_JOIN_TIMEOUT_SECONDS));
                if (thread.isAlive()) {
                    throw new IllegalStateException("worker thread still alive: " + thread.getName());
                }
            }
            if (!readyOk) {
                throw new IllegalStateException(
                        "workers did not become ready within " + READY_TIMEOUT_SECONDS + "s");
            }
            if (!finished) {
                throw new IllegalStateException(
                        "phase timed out after " + options.timeoutSeconds()
                                + "s: offered=" + Arrays.toString(offered)
                                + " receivedPrimary=" + Arrays.toString(receivedPrimary)
                                + " receivedFragments=" + Arrays.toString(receivedFragments));
            }
            Throwable workerFailure = failure.get();
            if (workerFailure != null) {
                throw new IllegalStateException(
                        "phase failed: offered=" + Arrays.toString(offered)
                                + " receivedPrimary=" + Arrays.toString(receivedPrimary)
                                + " receivedFragments=" + Arrays.toString(receivedFragments),
                        workerFailure);
            }

            long totalOffered = 0L;
            long totalReceivedBytes = 0L;
            long totalReceivedFragments = 0L;
            long totalBackpressure = 0L;
            long allSentFinishedAt = 0L;
            long allReceivedFinishedAt = 0L;
            for (int queue = 0; queue < queues; queue++) {
                long queueMessages = messagesPerQueue[queue];
                if (offered[queue] != queueMessages) {
                    throw new IllegalStateException("queue " + queue + " offered "
                            + offered[queue] + " != " + queueMessages);
                }
                if (workload.batched()) {
                    long expectedBytes = Math.multiplyExact(queueMessages, (long) messageBytes);
                    long expectedQueueFragments =
                            Math.multiplyExact(queueMessages, (long) fragmentsPerMessage);
                    if (receivedPrimary[queue] != expectedBytes) {
                        throw new IllegalStateException("queue " + queue + " received bytes "
                                + receivedPrimary[queue] + " != " + expectedBytes);
                    }
                    if (receivedFragments[queue] != expectedQueueFragments) {
                        throw new IllegalStateException("queue " + queue + " received fragments "
                                + receivedFragments[queue] + " != " + expectedQueueFragments);
                    }
                    totalReceivedBytes += receivedPrimary[queue];
                    totalReceivedFragments += receivedFragments[queue];
                } else {
                    if (receivedPrimary[queue] != queueMessages) {
                        throw new IllegalStateException("queue " + queue + " received "
                                + receivedPrimary[queue] + " != " + queueMessages);
                    }
                    receivedFragments[queue] = queueMessages;
                    totalReceivedBytes += Math.multiplyExact(queueMessages, (long) messageBytes);
                    totalReceivedFragments += queueMessages;
                }
                totalOffered += offered[queue];
                totalBackpressure += backpressure[queue];
                allSentFinishedAt = Math.max(allSentFinishedAt, sentFinishNanos[queue]);
                allReceivedFinishedAt = Math.max(allReceivedFinishedAt, receivedFinishNanos[queue]);
            }
            if (totalOffered != workload.totalMessages()) {
                throw new IllegalStateException("total offered mismatch: " + totalOffered
                        + " != " + workload.totalMessages());
            }
            if (totalReceivedBytes != workload.totalBytes()) {
                throw new IllegalStateException("total received bytes mismatch: "
                        + totalReceivedBytes + " != " + workload.totalBytes());
            }
            if (totalReceivedFragments != expectedFragments) {
                throw new IllegalStateException("total received fragments mismatch: "
                        + totalReceivedFragments + " != " + expectedFragments);
            }
            if (!workload.batched() && fragmentsPerMessage != 1) {
                throw new IllegalStateException("single-record benchmark received fragmented data");
            }
            return new PhaseResult(
                    phase, queues, totalOrders, workload.batchSize(),
                    workload.minMessagesPerQueue(), workload.maxMessagesPerQueue(),
                    workload.minOrdersPerQueue(), workload.maxOrdersPerQueue(),
                    workload.totalMessages(), messageBytes, workload.totalBytes(),
                    totalReceivedFragments, expectedFragments, maxPayloadBytes,
                    allReceivedFinishedAt - startedAtNanos,
                    allSentFinishedAt - startedAtNanos,
                    totalBackpressure, termBufferLength);
        } finally {
            closeAll(subscriptions);
            closeAll(publications);
            closeQuietly(consumerAeron);
            closeQuietly(producerAeron);
            closeQuietly(driver);
            deleteDirectoryQuietly(aeronDir);
        }
    }

    private static Workload buildWorkload(Options options, int queues, long totalOrders) {
        return options.batchSize() > 0
                ? buildBatchWorkload(options, queues, totalOrders)
                : buildSingleWorkload(options, queues, totalOrders);
    }

    private static Workload buildSingleWorkload(Options options, int queues, long totalOrders) {
        long perQueueOrders = totalOrders / queues;
        if (perQueueOrders <= 0L) {
            throw new IllegalArgumentException(
                    "per-queue order count must be > 0: " + perQueueOrders);
        }
        long timestamp = System.currentTimeMillis();
        UnsafeBuffer[][] payloads = new UnsafeBuffer[queues][SINGLE_TEMPLATES];
        int messageBytes = -1;
        for (int queue = 0; queue < queues; queue++) {
            for (int template = 0; template < SINGLE_TEMPLATES; template++) {
                long orderId = options.orderIdBase()
                        + (long) queue * perQueueOrders + template;
                OrderRequest request = new OrderRequest(
                        orderId,
                        ACCOUNT_ID,
                        SYMBOL_ID,
                        SIDE_SELL,
                        ORDER_TYPE_LIMIT,
                        PRICE,
                        QUANTITY,
                        CLIENT_ORDER_ID_PREFIX + orderId,
                        timestamp + template);
                byte[] encoded = OrderIngressCodec.encodeNewOrder(orderId, request);
                if (template == 0) {
                    OrderIngressCodec.Message decoded = OrderIngressCodec.decode(encoded);
                    if (!(decoded instanceof OrderIngressCodec.NewOrder newOrder)
                            || !newOrder.request().equals(request)
                            || newOrder.correlationId() != orderId) {
                        throw new IllegalStateException(
                                "encoded NEW_ORDER frame did not round-trip");
                    }
                }
                if (messageBytes < 0) {
                    messageBytes = encoded.length;
                } else if (encoded.length != messageBytes) {
                    throw new IllegalStateException(
                            "order payload size varies: expected=" + messageBytes
                                    + " actual=" + encoded.length);
                }
                payloads[queue][template] = new UnsafeBuffer(encoded);
            }
        }
        long[] messagesPerQueue = new long[queues];
        Arrays.fill(messagesPerQueue, perQueueOrders);
        return new Workload(
                queues, totalOrders, 0, messagesPerQueue, messageBytes, SINGLE_TEMPLATES,
                payloads);
    }

    private static Workload buildBatchWorkload(Options options, int queues, long totalOrders) {
        int batchSize = options.batchSize();
        long totalBatches = totalOrders / batchSize;
        long batchesPerQueue = totalBatches / queues;
        long remainder = totalBatches % queues;
        long[] messagesPerQueue = new long[queues];
        for (int queue = 0; queue < queues; queue++) {
            messagesPerQueue[queue] = batchesPerQueue + (queue < remainder ? 1L : 0L);
        }

        long timestamp = System.currentTimeMillis();
        UnsafeBuffer[][] payloads = new UnsafeBuffer[queues][BATCH_TEMPLATES];
        int messageBytes = -1;
        for (int queue = 0; queue < queues; queue++) {
            for (int template = 0; template < BATCH_TEMPLATES; template++) {
                long firstOrderId = Math.addExact(
                        options.orderIdBase(),
                        Math.multiplyExact(
                                (long) queue * BATCH_TEMPLATES + template, (long) batchSize));
                List<OrderRequest> orders = new ArrayList<>(batchSize);
                for (int i = 0; i < batchSize; i++) {
                    long orderId = Math.addExact(firstOrderId, i);
                    orders.add(new OrderRequest(
                            orderId,
                            ACCOUNT_ID,
                            SYMBOL_ID,
                            SIDE_SELL,
                            ORDER_TYPE_LIMIT,
                            PRICE,
                            QUANTITY,
                            CLIENT_ORDER_ID_PREFIX + orderId,
                            timestamp + i));
                }
                BatchRecord batch = new BatchRecord(orders);
                byte[] encoded = encodeBatchRecord(batch);
                if (template == 0) {
                    BatchRecord decoded = decodeBatchRecord(encoded);
                    if (!decoded.equals(batch)) {
                        throw new IllegalStateException(
                                "encoded BatchRecord did not round-trip");
                    }
                }
                if (messageBytes < 0) {
                    messageBytes = encoded.length;
                } else if (encoded.length != messageBytes) {
                    throw new IllegalStateException(
                            "batch payload size varies: expected=" + messageBytes
                                    + " actual=" + encoded.length);
                }
                payloads[queue][template] = new UnsafeBuffer(encoded);
            }
        }
        return new Workload(
                queues, totalOrders, batchSize, messagesPerQueue, messageBytes, BATCH_TEMPLATES,
                payloads);
    }

    /**
     * 测试内批次帧：{@code int32 count} + 顺序拼接的 {@code count} 个 NEW_ORDER 帧。
     * 不改变生产 {@link OrderIngressCodec} 的既有消息类型；每个 NEW_ORDER 帧仍由
     * {@link OrderIngressCodec#encodeNewOrder(long, OrderRequest)} 生成。
     */
    private static byte[] encodeBatchRecord(BatchRecord batch) {
        int count = batch.orders().size();
        if (count <= 0) {
            throw new IllegalArgumentException("BatchRecord must contain at least one order");
        }
        try (ByteArrayOutputStream bytes =
                        new ByteArrayOutputStream(BATCH_HEADER_BYTES + count * 80);
                DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(count);
            for (OrderRequest order : batch.orders()) {
                out.write(OrderIngressCodec.encodeNewOrder(order.orderId(), order));
            }
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to encode BatchRecord", e);
        }
    }

    private static BatchRecord decodeBatchRecord(byte[] payload) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            int count = in.readInt();
            if (count <= 0) {
                throw new IllegalArgumentException("invalid BatchRecord count: " + count);
            }
            List<OrderRequest> orders = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                if (in.readByte() != OrderIngressCodec.TYPE_NEW_ORDER) {
                    throw new IllegalArgumentException("batch record contains a non-NEW_ORDER frame");
                }
                long correlationId = in.readLong();
                OrderRequest request = new OrderRequest(
                        in.readLong(), in.readLong(), in.readInt(), in.readByte(), in.readByte(),
                        in.readLong(), in.readLong(), in.readUTF(), in.readLong());
                if (correlationId != request.orderId()) {
                    throw new IllegalArgumentException("batch record correlation id mismatch");
                }
                orders.add(request);
            }
            if (in.available() != 0) {
                throw new IllegalArgumentException(
                        "batch record has " + in.available() + " trailing bytes");
            }
            return new BatchRecord(orders);
        } catch (IOException e) {
            throw new IllegalArgumentException("failed to decode BatchRecord", e);
        }
    }

    private static void producerLoop(
            int queue,
            Publication publication,
            UnsafeBuffer[] payloads,
            int payloadBytes,
            long target,
            int templateMask,
            long[] offered,
            long[] backpressure,
            long[] sentFinishNanos,
            CountDownLatch ready,
            CountDownLatch start,
            CountDownLatch done,
            AtomicBoolean abort,
            AtomicReference<Throwable> failure,
            IdleStrategy idle) {
        long count = 0L;
        long backpressureCount = 0L;
        ready.countDown();
        try {
            if (!start.await(READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException("producer start latch timed out");
            }
            for (long i = 0L; i < target; i++) {
                if ((i & 0xFFFL) == 0L) {
                    checkAbort(abort, "producer-" + queue);
                }
                UnsafeBuffer payload = payloads[(int) (i & templateMask)];
                long result;
                while ((result = publication.offer(payload, 0, payloadBytes)) < 0L) {
                    if (result == Publication.CLOSED) {
                        throw new IllegalStateException(
                                "publication closed: queue=" + queue + " sent=" + count);
                    }
                    backpressureCount++;
                    idle.idle(0);
                    checkAbort(abort, "producer-" + queue);
                }
                count++;
            }
            sentFinishNanos[queue] = System.nanoTime();
        } catch (Throwable t) {
            recordFailure(failure, abort, "producer-" + queue, t);
        } finally {
            offered[queue] = count;
            backpressure[queue] = backpressureCount;
            done.countDown();
        }
    }

    /** 单条模式：每条消息为 1 个 fragment，poll 返回的 fragment 数即消息数。 */
    private static void consumerLoop(
            int queue,
            Subscription subscription,
            long target,
            long[] receivedMessages,
            long[] receivedFinishNanos,
            CountDownLatch ready,
            CountDownLatch start,
            CountDownLatch done,
            AtomicBoolean abort,
            AtomicReference<Throwable> failure,
            IdleStrategy idle,
            int fragmentLimit) {
        long count = 0L;
        ready.countDown();
        try {
            if (!start.await(READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException("subscriber start latch timed out");
            }
            while (count < target) {
                checkAbort(abort, "subscriber-" + queue);
                int fragments = subscription.poll(NOOP_FRAGMENT_HANDLER, fragmentLimit);
                count += fragments;
                idle.idle(fragments);
            }
            if (count != target) {
                throw new IllegalStateException(
                        "subscriber received too many messages: queue=" + queue
                                + " received=" + count + " expected=" + target);
            }
            receivedFinishNanos[queue] = System.nanoTime();
        } catch (Throwable t) {
            recordFailure(failure, abort, "subscriber-" + queue, t);
        } finally {
            receivedMessages[queue] = count;
            done.countDown();
        }
    }

    /**
     * 批次模式：大消息会被 Aeron 按 maxPayloadLength 自动拆成多个 fragment。
     * 这里统计收到的总字节数与 fragment 数，二者分别与预期完全相等才视为全部送达；
     * 不做 fragment 重组拷贝，也不逐批解码，保持传输层单测口径。
     */
    private static void consumerBatchLoop(
            int queue,
            Subscription subscription,
            long expectedBytes,
            long expectedFragments,
            long[] receivedBytes,
            long[] receivedFragments,
            long[] receivedFinishNanos,
            CountDownLatch ready,
            CountDownLatch start,
            CountDownLatch done,
            AtomicBoolean abort,
            AtomicReference<Throwable> failure,
            IdleStrategy idle,
            int fragmentLimit) {
        ByteCountingHandler handler = new ByteCountingHandler();
        long fragmentCount = 0L;
        ready.countDown();
        try {
            if (!start.await(READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException("subscriber start latch timed out");
            }
            while (handler.bytes < expectedBytes) {
                checkAbort(abort, "subscriber-" + queue);
                int fragments = subscription.poll(handler, fragmentLimit);
                fragmentCount += fragments;
                idle.idle(fragments);
            }
            if (handler.bytes != expectedBytes || fragmentCount != expectedFragments) {
                throw new IllegalStateException(
                        "batch subscriber count mismatch: queue=" + queue
                                + " bytes=" + handler.bytes + "/" + expectedBytes
                                + " fragments=" + fragmentCount + "/" + expectedFragments);
            }
            receivedBytes[queue] = handler.bytes;
            receivedFragments[queue] = fragmentCount;
            receivedFinishNanos[queue] = System.nanoTime();
        } catch (Throwable t) {
            recordFailure(failure, abort, "subscriber-" + queue, t);
        } finally {
            // 正常路径已写入同值；异常路径保留部分进度供诊断。
            receivedBytes[queue] = handler.bytes;
            receivedFragments[queue] = fragmentCount;
            done.countDown();
        }
    }

    private static void awaitConnected(
            Publication[] publications, Subscription[] subscriptions) throws InterruptedException {
        long deadline = System.nanoTime() + CONNECT_TIMEOUT_NANOS;
        boolean allConnected = false;
        while (!allConnected) {
            allConnected = true;
            for (Publication publication : publications) {
                if (!publication.isConnected()) {
                    allConnected = false;
                    break;
                }
            }
            if (allConnected) {
                for (Subscription subscription : subscriptions) {
                    if (!subscription.isConnected()) {
                        allConnected = false;
                        break;
                    }
                }
            }
            if (allConnected) {
                return;
            }
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("Aeron publications/subscriptions not connected");
            }
            Thread.sleep(1L);
        }
    }

    private static void checkAbort(AtomicBoolean abort, String worker) {
        if (abort.get()) {
            throw new IllegalStateException("benchmark aborted: " + worker);
        }
    }

    private static void recordFailure(
            AtomicReference<Throwable> failure, AtomicBoolean abort, String worker, Throwable t) {
        abort.set(true);
        if (failure.compareAndSet(null, t)) {
            System.err.println("BENCH_WORKER_FAILURE worker=" + worker + " error=" + t);
        }
    }

    private static void printResult(String prefix, PhaseResult result) {
        double wallMs = result.wallNanos() / 1_000_000.0;
        double allSentMs = result.allSentNanos() / 1_000_000.0;
        double seconds = result.wallNanos() / 1_000_000_000.0;
        if (!result.batched()) {
            long perQueueOrders = result.totalOrders() / result.queues();
            System.out.printf(Locale.ROOT,
                    "%s queues=%d per_queue_orders=%d total_orders=%d payload_bytes=%d "
                            + "total_bytes=%d wall_ms=%.1f all_sent_ms=%.1f orders_per_s=%.0f "
                            + "m_orders_per_s=%.3f mb_per_s=%.1f backpressure_attempts=%d "
                            + "term_buffer_bytes=%d%n",
                    prefix, result.queues(), perQueueOrders, result.totalOrders(),
                    result.messageBytes(), result.totalBytes(), wallMs, allSentMs,
                    result.totalOrders() / seconds,
                    result.totalOrders() / seconds / 1_000_000.0,
                    result.totalBytes() / seconds / 1_000_000.0,
                    result.backpressureAttempts(), result.termBufferLength());
        } else {
            System.out.printf(Locale.ROOT,
                    "%s queues=%d per_queue_batches=%d..%d per_queue_orders=%d..%d "
                            + "total_batches=%d batch_size=%d total_orders=%d message_bytes=%d "
                            + "total_bytes=%d fragments=%d expected_fragments=%d "
                            + "max_payload_bytes=%d wall_ms=%.1f all_sent_ms=%.1f "
                            + "orders_per_s=%.0f batches_per_s=%.0f m_orders_per_s=%.3f "
                            + "mb_per_s=%.1f backpressure_attempts=%d term_buffer_bytes=%d%n",
                    prefix, result.queues(), result.minMessagesPerQueue(),
                    result.maxMessagesPerQueue(), result.minOrdersPerQueue(),
                    result.maxOrdersPerQueue(), result.totalMessages(), result.batchSize(),
                    result.totalOrders(), result.messageBytes(), result.totalBytes(),
                    result.totalFragments(), result.expectedFragments(),
                    result.maxPayloadBytes(), wallMs, allSentMs,
                    result.totalOrders() / seconds,
                    result.totalMessages() / seconds,
                    result.totalOrders() / seconds / 1_000_000.0,
                    result.totalBytes() / seconds / 1_000_000.0,
                    result.backpressureAttempts(), result.termBufferLength());
        }
    }

    private static void printSummary(List<PhaseResult> results, Options options) {
        double baselineWallNanos = 0.0;
        for (PhaseResult result : results) {
            if (result.queues() == 1) {
                baselineWallNanos = result.wallNanos();
                break;
            }
        }
        if (options.batchSize() == 0) {
            System.out.println(
                    "BENCH_SUMMARY queues,per_queue_orders,total_orders,payload_bytes,total_bytes,"
                            + "wall_ms,all_sent_ms,orders_per_s,m_orders_per_s,mb_per_s,"
                            + "per_queue_orders_per_s,backpressure_attempts,speedup_vs_1q");
            for (PhaseResult result : results) {
                double seconds = result.wallNanos() / 1_000_000_000.0;
                long perQueueOrders = result.totalOrders() / result.queues();
                double speedup = baselineWallNanos > 0.0
                        ? baselineWallNanos / result.wallNanos()
                        : Double.NaN;
                System.out.printf(Locale.ROOT,
                        "%d,%d,%d,%d,%d,%.1f,%.1f,%.0f,%.3f,%.1f,%.0f,%d,%.4f%n",
                        result.queues(), perQueueOrders, result.totalOrders(),
                        result.messageBytes(), result.totalBytes(),
                        result.wallNanos() / 1_000_000.0,
                        result.allSentNanos() / 1_000_000.0,
                        result.totalOrders() / seconds,
                        result.totalOrders() / seconds / 1_000_000.0,
                        result.totalBytes() / seconds / 1_000_000.0,
                        perQueueOrders / seconds,
                        result.backpressureAttempts(), speedup);
            }
        } else {
            System.out.println(
                    "BENCH_BATCH_SUMMARY queues,per_queue_batches_min,per_queue_batches_max,"
                            + "per_queue_orders_min,per_queue_orders_max,total_batches,batch_size,"
                            + "total_orders,message_bytes,total_bytes,fragments,wall_ms,"
                            + "all_sent_ms,orders_per_s,batches_per_s,m_orders_per_s,mb_per_s,"
                            + "backpressure_attempts,speedup_vs_1q");
            for (PhaseResult result : results) {
                double seconds = result.wallNanos() / 1_000_000_000.0;
                double speedup = baselineWallNanos > 0.0
                        ? baselineWallNanos / result.wallNanos()
                        : Double.NaN;
                System.out.printf(Locale.ROOT,
                        "%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%.1f,%.1f,%.0f,%.0f,%.3f,%.1f,%d,%.4f%n",
                        result.queues(), result.minMessagesPerQueue(),
                        result.maxMessagesPerQueue(), result.minOrdersPerQueue(),
                        result.maxOrdersPerQueue(), result.totalMessages(), result.batchSize(),
                        result.totalOrders(), result.messageBytes(), result.totalBytes(),
                        result.totalFragments(), result.wallNanos() / 1_000_000.0,
                        result.allSentNanos() / 1_000_000.0,
                        result.totalOrders() / seconds,
                        result.totalMessages() / seconds,
                        result.totalOrders() / seconds / 1_000_000.0,
                        result.totalBytes() / seconds / 1_000_000.0,
                        result.backpressureAttempts(), speedup);
            }
        }
        System.out.printf(Locale.ROOT,
                "BENCH_CONFIG_ECHO total_orders=%d warmup_orders=%d batch_size=%d idle=%s "
                        + "total_bytes=%d%n",
                options.totalOrders(), options.warmupOrders(), options.batchSize(),
                IDLE_STRATEGY_LABEL, results.isEmpty() ? 0L : results.get(0).totalBytes());
    }

    private static void closeAll(AutoCloseable[] resources) {
        if (resources == null) {
            return;
        }
        for (Object resource : Arrays.asList(resources)) {
            if (resource instanceof AutoCloseable closeable) {
                closeQuietly(closeable);
            }
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static void deleteDirectoryQuietly(Path directory) {
        if (directory == null || !Files.exists(directory)) {
            return;
        }
        try (var paths = Files.walk(directory)) {
            paths.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (Exception ignored) {
                    // best effort; driver may still hold mapped files briefly on Windows
                }
            });
        } catch (Exception e) {
            System.err.println("BENCH_CLEANUP_WARN dir=" + directory + " error=" + e);
        }
    }

    private static Path createRunDirectory(Path root) throws Exception {
        String stamp = LocalDateTime.now().format(
                DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS"));
        Path candidate = root.resolve("run-" + stamp);
        int suffix = 1;
        while (true) {
            try {
                return Files.createDirectory(candidate);
            } catch (java.nio.file.FileAlreadyExistsException e) {
                candidate = root.resolve("run-" + stamp + "-" + suffix++);
            }
        }
    }

    private static void deleteIfEmpty(Path directory) {
        if (directory == null) {
            return;
        }
        try (var entries = Files.list(directory)) {
            if (entries.findAny().isEmpty()) {
                Files.deleteIfExists(directory);
            }
        } catch (Exception ignored) {
            // best effort
        }
    }
}
