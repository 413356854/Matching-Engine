package com.me.aeron;

import com.me.seq.aeron.SeqAeronConfig;
import com.me.seq.aeron.SeqAeronDriver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * 单 jar / 内嵌 seq 模式下，在本进程托管 <b>seq.aeron driver</b>。
 *
 * <p>driver 的代码与生命周期归 seq 模块（{@link SeqAeronDriver}）；本类只是 Spring
 * 装配层，负责在业务客户端连接之前把 driver 拉起来。独立部署时
 * {@code app.aeron.embedded-driver=false}，driver 由 seq 进程的
 * {@code SeqServerMain} 托管，本 bean 空转。
 *
 * <p>phase=54：早于 Aeron 客户端连接（{@link AeronMediaDriver}，55）、
 * seq receiver（{@code SeqReceiverLifecycle}，56）和全部发布者/消费者（56+）；
 * 停止顺序相反，客户端先关、driver 后关。
 */
public final class SeqAeronHost implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SeqAeronHost.class);

    private final AeronProperties properties;

    private volatile SeqAeronDriver driver;
    private volatile boolean running;

    public SeqAeronHost(AeronProperties properties) {
        this.properties = properties;
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        running = true;
        if (!properties.embeddedDriver()) {
            log.debug("seq aeron driver is hosted externally; clients will connect to dir={}",
                    properties.dir());
            return;
        }
        driver = SeqAeronDriver.launch(new SeqAeronConfig(
                properties.dir(),
                properties.termBufferLength(),
                properties.dirDeleteOnStart(),
                false));
        log.debug("seq aeron driver hosted in-process: dir={}, termBuffer={}",
                driver.aeronDir(), properties.termBufferLength());
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        SeqAeronDriver current = driver;
        driver = null;
        if (current != null) {
            current.close();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 54;
    }
}
