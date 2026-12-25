package com.exchange;

import com.exchange.admin.AdminApplication;
import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.bootstrap.launcher.AccountMain;
import com.exchange.bootstrap.launcher.GatewayMain;
import com.exchange.bootstrap.launcher.HistoryMain;
import com.exchange.bootstrap.launcher.MarketDataMain;
import com.exchange.bootstrap.launcher.OrderMain;
import com.exchange.bootstrap.launcher.ShadowMain;
import com.exchange.bootstrap.launcher.WalMain;
import com.exchange.bootstrap.launcher.WebSocketMain;
import com.exchange.monitor.MonitorApplication;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.boot.builder.SpringApplicationBuilder;

/**
 * Development monolith entry point.
 *
 * <p>All original applications are kept untouched and are started in one JVM here:</p>
 * <ul>
 *   <li>the plain-Java services call their original launchers, which read their own
 *       {@code config/<service>.properties} via {@link ServiceConfig};</li>
 *   <li>{@link AdminApplication} is started with its original Spring Boot main and therefore
 *       keeps using the admin module's {@code application.yml};</li>
 *   <li>{@link MonitorApplication} keeps using its own copied {@code application.yml} from
 *       {@code classpath:/monitor-config/application.yml}, referenced explicitly below
 *       (both modules have a file named {@code application.yml}, so they cannot both live at
 *       the classpath root of the single JAR).</li>
 * </ul>
 *
 * <p>WAL is started first because it hosts the embedded Aeron MediaDriver; the other services
 * connect to that same driver in-process and therefore still use the original Aeron channels,
 * streams and configuration files.</p>
 */
public final class SingleApplication {

    private static final Logger LOG = System.getLogger(SingleApplication.class.getName());
    private static final AtomicBoolean STOPPING = new AtomicBoolean();
    private static final long WAL_READY_TIMEOUT_MILLIS =
            Long.getLong("single.wal-ready-timeout-ms", 30_000L);
    private static final String MONITOR_CONFIG_LOCATION =
            "classpath:/monitor-config/application.yml";
    /**
     * 单体 classpath 里有 admin 才需要的 JDBC/Flyway/Kafka 依赖；monitor 原本只有
     * web + actuator，启动它的子上下文时排除这些 admin 专属自动配置，保持 monitor 的
     * 原始配置语义。数据库与 Kafka 自动配置只由 AdminApplication 的子上下文加载。
     */
    private static final String MONITOR_AUTOCONFIG_EXCLUDES = String.join(",",
            "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
            "org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration",
            "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration");

    private SingleApplication() {
    }

    public static void main(String[] args) {
        // 机器人模块访问币安时需要读取 Windows 系统代理；必须在任何服务/HttpClient
        // 首次触发 ProxySelector 默认选择器初始化之前设置（单体里各服务共享同一 JVM）。
        System.setProperty("java.net.useSystemProxies", "true");
        try {
            startMonolith(args);
        } catch (Throwable error) {
            stopAfterFailure("SingleApplication", error);
        }
    }

    private static void startMonolith(String[] args) throws Exception {
        ServiceConfig walConfig = ServiceConfig.load("wal");
        Path aeronDir = Path.of(walConfig.get("aeron.dir", "./data/aeron")).toAbsolutePath();

        long walStartedAt = System.currentTimeMillis();
        launchCoreService("wal", () -> WalMain.main(args));
        awaitAeronDriver(aeronDir, walStartedAt);

        // 其余核心服务沿用各自原启动入口（各自读取 config/<service>.properties）。
        launchCoreService("history", () -> HistoryMain.main(args));
        launchCoreService("account", () -> AccountMain.main(args));
        launchCoreService("order", () -> OrderMain.main(args));
        launchCoreService("marketdata", () -> MarketDataMain.main(args));
        launchCoreService("websocket", () -> WebSocketMain.main(args));
        launchCoreService("gateway", () -> GatewayMain.main(args));
        launchCoreService("shadow", () -> ShadowMain.main(args));

        // Spring Boot 子应用：monitor 使用独立目录里的 application.yml，admin 使用其原有配置。
        try {
            new SpringApplicationBuilder(MonitorApplication.class)
                    .properties("spring.config.location=" + MONITOR_CONFIG_LOCATION)
                    .properties("spring.autoconfigure.exclude=" + MONITOR_AUTOCONFIG_EXCLUDES)
                    .run(args);
        } catch (Throwable error) {
            stopAfterFailure("monitor", error);
            return;
        }
        try {
            AdminApplication.main(args);
        } catch (Throwable error) {
            stopAfterFailure("admin", error);
            return;
        }
        LOG.log(Level.INFO,
                "exchange monolith started: wal/history/account/order/marketdata/websocket/"
                        + "gateway/shadow + admin(8081)/monitor(8082) in one JVM");
    }

    /**
     * 启动原始核心服务入口。原启动器的 main 在初始化完成后会阻塞等待退出，因此放到独立线程。
     */
    private static void launchCoreService(String name, ThrowingRunnable task) {
        Runnable body = () -> {
            try {
                task.run();
                stopAfterFailure(name, new IllegalStateException("service launcher returned: " + name));
            } catch (Throwable error) {
                stopAfterFailure(name, error);
            }
        };
        Thread thread = new Thread(body, "single-" + name);
        thread.setDaemon(false);
        thread.start();
    }

    /**
     * WAL 服务先创建内嵌 Aeron MediaDriver，再启动 WAL consumer。等 driver 的 CnC 文件出现
     * （且在本次启动之后更新）再启动其他服务，避免客户端连接的竞态。
     */
    private static void awaitAeronDriver(Path aeronDir, long startedAtMillis)
            throws InterruptedException {
        Path cncFile = aeronDir.resolve("cnc.dat");
        long deadline = System.nanoTime() + WAL_READY_TIMEOUT_MILLIS * 1_000_000L;
        while (true) {
            if (Files.isRegularFile(cncFile)) {
                try {
                    if (Files.getLastModifiedTime(cncFile).toMillis() >= startedAtMillis) {
                        LOG.log(Level.INFO, "embedded Aeron driver is ready: {0}", cncFile);
                        return;
                    }
                } catch (java.io.IOException ignored) {
                    // driver 正在创建/替换 CnC 文件，下一轮再检查
                }
            }
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException(
                        "embedded Aeron driver not ready within " + WAL_READY_TIMEOUT_MILLIS
                                + "ms: " + cncFile);
            }
            Thread.sleep(25L);
        }
    }

    private static void stopAfterFailure(String source, Throwable error) {
        if (!STOPPING.compareAndSet(false, true)) {
            return;
        }
        LOG.log(Level.ERROR, "monolith child failed [" + source + "], stopping JVM", error);
        // 其他非 daemon 线程仍在运行，main 抛异常无法结束进程；直接以非零码停止。
        Runtime.getRuntime().halt(1);
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }
}
