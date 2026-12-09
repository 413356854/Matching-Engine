package com.me.seq.receiver;

import com.me.seq.aeron.SeqAeronConfig;
import com.me.seq.aeron.SeqAeronDriver;
import io.aeron.Aeron;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 独立部署的 seq 服务：一个进程同时承载 <b>seq.aeron driver</b> 与 {@link SeqReceiver}。
 *
 * <p>部署形态取代原先“独立 media driver 进程 + SeqReceiverMain”的两进程组合：
 * <ul>
 *   <li>driver 归 seq：业务进程崩溃不会带走 term buffer，receiver 可继续消费尾部帧；</li>
 *   <li>业务进程只做客户端：{@code app.aeron.embedded-driver=false}，并连接到
 *       与这里相同的 {@code AERON_DIR}；</li>
 *   <li>业务进程必须关闭内嵌 receiver（{@code app.seq-receiver.enabled=false}），
 *       否则两个 receiver 会各自收到同一 stream 的全量副本并写两份 WAL。</li>
 * </ul>
 *
 * <p>参数/环境变量：
 * <pre>
 *   SEQ_WAL_DIR   WAL 目录，默认 ./seq-receiver-wal（也可用 args[0]）
 *   AERON_DIR     driver 目录，默认 ./target/aeron（也可用 args[1]）
 *   -Daeron.ipc.term.buffer.length      driver 默认 term 长度，默认 16777216
 *   -Daeron.dir.delete.on.start         driver 启动是否清空目录，默认 false
 * </pre>
 *
 * <p>关闭顺序：receiver 先排空 append 订阅并刷盘，再关 Aeron 客户端，最后关 driver。
 */
public final class SeqServerMain {

    private static final Logger log = LoggerFactory.getLogger(SeqServerMain.class);

    private static final String CHANNEL = "aeron:ipc";
    private static final int ORDER_APPEND_STREAM_ID = 2001;
    private static final int ACCOUNT_APPEND_STREAM_ID = 2007;
    private static final int ADMIN_APPEND_STREAM_ID = 2008;
    private static final int QUERY_STREAM_ID = 2005;
    private static final int RESPONSE_STREAM_ID = 2006;
    private static final int DEFAULT_TERM_BUFFER_LENGTH = 16 * 1024 * 1024;
    private static final long DRIVER_READY_TIMEOUT_MS = 30_000L;

    private SeqServerMain() {
    }

    public static void main(String[] args) throws Exception {
        String walDir = envOr("SEQ_WAL_DIR", args.length > 0 ? args[0] : "./seq-receiver-wal");
        String aeronDir = envOr("AERON_DIR", args.length > 1 ? args[1] : "./target/aeron");
        int termBufferLength = Integer.getInteger(
                "aeron.ipc.term.buffer.length", DEFAULT_TERM_BUFFER_LENGTH);
        boolean dirDeleteOnStart = Boolean.parseBoolean(
                System.getProperty("aeron.dir.delete.on.start", "false"));

        SeqAeronDriver driver = SeqAeronDriver.launch(new SeqAeronConfig(
                aeronDir, termBufferLength, dirDeleteOnStart, false));
        Aeron aeron = null;
        SeqReceiver receiver = null;
        try {
            if (!SeqAeronDriver.awaitReady(aeronDir, DRIVER_READY_TIMEOUT_MS)) {
                throw new IllegalStateException(
                        "seq aeron driver did not create cnc.dat: " + aeronDir);
            }
            aeron = Aeron.connect(new Aeron.Context()
                    .aeronDirectoryName(Path.of(aeronDir).toAbsolutePath().normalize().toString()));
            receiver = new SeqReceiver(aeron, Path.of(walDir).toAbsolutePath(),
                    CHANNEL, ORDER_APPEND_STREAM_ID, ACCOUNT_APPEND_STREAM_ID,
                    ADMIN_APPEND_STREAM_ID, QUERY_STREAM_ID, RESPONSE_STREAM_ID);
            receiver.start();
            log.debug("seq-server started: aeronDir={}, walDir={}, termBuffer={}",
                    aeronDir, walDir, termBufferLength);
        } catch (RuntimeException e) {
            if (receiver != null) {
                receiver.close();
            }
            if (aeron != null) {
                aeron.close();
            }
            driver.close();
            throw e;
        }

        SeqReceiver currentReceiver = receiver;
        Aeron currentAeron = aeron;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            // receiver.close() 会先排空 append 订阅，再关闭订阅与 WAL。
            currentReceiver.close();
            currentAeron.close();
            driver.close();
        }, "seq-server-shutdown"));
        new CountDownLatch(1).await();
    }

    private static String envOr(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
