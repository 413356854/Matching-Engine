package com.me.seq.aeron;

import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.agrona.CloseHelper;

/**
 * seq 模块自带的 Aeron media driver（seq.aeron）。
 *
 * <p><b>为什么 driver 归 seq</b>：业务进程 offer 的帧先进入 driver 的 term buffer，
 * 再由 SeqReceiver 消费并写入 WAL。driver 如果内嵌在业务进程，业务崩溃时 term buffer
 * 随之丢失；把 driver 放到 seq 进程后，业务崩溃只影响发布端，seq 与服务端 driver 仍然
 * 存活，SeqReceiver 可以继续把尾部帧消费进 WAL。
 *
 * <p>本类是纯 JDK：单 jar 内嵌（{@code SeqAeronHost}）与独立部署（{@code SeqServerMain}）
 * 共用同一套启动/关闭逻辑。业务进程不直接使用本类，只通过 {@code Aeron.connect}
 * 连接 {@link #aeronDir()}。
 */
public final class SeqAeronDriver implements AutoCloseable {

    /** cnc.dat 出现即表示 driver 已就绪，Aeron 客户端可以连接。 */
    private static final String CNC_FILE = "cnc.dat";

    private final MediaDriver driver;
    private final String aeronDir;

    private SeqAeronDriver(MediaDriver driver, String aeronDir) {
        this.driver = driver;
        this.aeronDir = aeronDir;
    }

    /**
     * 启动 media driver。
     *
     * @throws IllegalStateException 启动失败（目录不可写、端口/文件锁冲突等）
     */
    public static SeqAeronDriver launch(SeqAeronConfig config) {
        String aeronDir = Path.of(config.dir()).toAbsolutePath().normalize().toString();
        MediaDriver.Context context = new MediaDriver.Context()
                .aeronDirectoryName(aeronDir)
                .dirDeleteOnStart(config.dirDeleteOnStart())
                .dirDeleteOnShutdown(config.dirDeleteOnShutdown())
                .ipcTermBufferLength(config.termBufferLength())
                .publicationTermBufferLength(config.termBufferLength());
        try {
            return new SeqAeronDriver(MediaDriver.launch(context), aeronDir);
        } catch (RuntimeException e) {
            throw new IllegalStateException(
                    "failed to launch seq aeron driver: dir=" + aeronDir, e);
        }
    }

    /**
     * 等待 driver 创建 {@code cnc.dat}（客户端连接入口）。
     *
     * @return true 表示在超时前就绪；false 表示超时或线程被中断
     */
    public static boolean awaitReady(String dir, long timeoutMs) {
        Path cnc = Path.of(dir).toAbsolutePath().normalize().resolve(CNC_FILE);
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(Math.max(1L, timeoutMs));
        while (System.nanoTime() < deadline) {
            if (Files.isRegularFile(cnc)) {
                return true;
            }
            try {
                Thread.sleep(10L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return Files.isRegularFile(cnc);
            }
        }
        return Files.isRegularFile(cnc);
    }

    /** driver 目录（绝对路径）；业务进程的 {@code app.aeron.dir} 必须与之一致。 */
    public String aeronDir() {
        return aeronDir;
    }

    @Override
    public void close() {
        CloseHelper.quietClose(driver);
    }
}
