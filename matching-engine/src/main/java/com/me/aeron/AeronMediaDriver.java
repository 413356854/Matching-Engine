package com.me.aeron;

import io.aeron.Aeron;
import io.aeron.exceptions.DriverTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.agrona.CloseHelper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Aeron 客户端连接：连接 <b>seq 模块托管的 media driver（seq.aeron）</b>。
 *
 * <p><b>本类不再启动 driver</b>。driver 归 seq 模块：
 * <ul>
 *   <li>单 jar / 内嵌 seq：{@link SeqAeronHost}（phase 54）在本进程启动 driver；</li>
 *   <li>独立部署：seq 进程的 {@code SeqServerMain} 托管 driver，本进程只连接。</li>
 * </ul>
 * 本类在 phase 55 连接，早于 seq receiver（56）与全部发布者/消费者（56+），保证
 * 业务拿到的 {@link Aeron} 客户端在 driver 就绪之后才创建。
 *
 * <p>独立部署时 seq 进程可能比业务进程晚就绪：这里先等 {@code cnc.dat} 出现，再重试
 * {@link Aeron#connect(Aeron.Context)}，超时后带原因启动失败，避免在无 driver 的
 * 状态下把发布者/消费者拉起来。
 */
public final class AeronMediaDriver implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(AeronMediaDriver.class);

    /** 连接 seq driver 的总超时；独立部署时覆盖 seq 进程启动 + 回放的时间。 */
    private static final long CONNECT_TIMEOUT_MS = 60_000L;
    private static final long CONNECT_RETRY_MILLIS = 200L;
    private static final String CNC_FILE = "cnc.dat";

    private final AeronProperties properties;

    private volatile Aeron aeron;
    private volatile boolean running;

    public AeronMediaDriver(AeronProperties properties) {
        this.properties = properties;
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        String aeronDir = Path.of(properties.dir()).toAbsolutePath().normalize().toString();
        aeron = connectWithRetry(aeronDir);
        running = true;
        log.debug("aeron client connected to seq driver: dir={}, embeddedDriver={}",
                aeronDir, properties.embeddedDriver());
    }

    /**
     * 等待 seq driver 的 cnc.dat 后连接；driver 未就绪时在总超时内重试。
     *
     * <p>内嵌模式下 driver 由 {@link SeqAeronHost} 在上一 phase 启动，通常一次就绪；
     * 独立模式下这里等价于等待 seq 进程启动。
     */
    private static Aeron connectWithRetry(String aeronDir) {
        Path cnc = Path.of(aeronDir).resolve(CNC_FILE);
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(CONNECT_TIMEOUT_MS);
        RuntimeException lastFailure = null;
        while (System.nanoTime() < deadline) {
            if (Files.isRegularFile(cnc)) {
                try {
                    return Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir));
                } catch (DriverTimeoutException e) {
                    // driver 正在初始化 / 正在重启：重试。
                    lastFailure = e;
                } catch (RuntimeException e) {
                    // 目录存在但不可用（权限、损坏、driver 刚退出）：带上原因继续重试。
                    lastFailure = e;
                }
            }
            try {
                Thread.sleep(CONNECT_RETRY_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(
                        "interrupted while connecting to seq aeron driver: dir=" + aeronDir, e);
            }
        }
        throw new IllegalStateException("seq aeron driver not ready within "
                + CONNECT_TIMEOUT_MS + "ms: dir=" + aeronDir
                + "; start the seq process (SeqServerMain) first", lastFailure);
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        CloseHelper.quietClose(aeron);
        aeron = null;
        log.debug("aeron client disconnected from seq driver");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        // 晚于 seq driver 宿主（54），早于 seq receiver（56）与业务发布者/消费者。
        return 55;
    }

    /**
     * 连接后的 Aeron 客户端；必须在 {@link #start()} 之后调用。
     */
    public Aeron aeron() {
        Aeron current = aeron;
        if (current == null) {
            throw new IllegalStateException("aeron client is not started");
        }
        return current;
    }
}
