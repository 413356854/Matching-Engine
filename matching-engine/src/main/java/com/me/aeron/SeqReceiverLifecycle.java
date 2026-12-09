package com.me.aeron;

import com.me.metrics.QueueBacklogStats;
import com.me.seq.receiver.SeqReceiver;
import java.io.IOException;
import java.nio.file.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * 演示版内嵌序列号模块：与应用同一进程、共享 media driver，启动 / 停止
 * {@link SeqReceiver}。
 *
 * <p>只是部署形态：业务侧不读进程内对象，仍通过 Aeron 与序列号模块通信
 * （2001 order append、2007 account append、2008 admin append、2005 查询 /
 * 2006 响应）。生产上同一份
 * {@link SeqReceiver} 代码由
 * {@code SeqReceiverMain} 独立部署，通信方式不变。
 *
 * <p>phase=56：晚于 media driver（55），早于发送方和 Kafka 消费者；停止顺序相反。
 */
public final class SeqReceiverLifecycle implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SeqReceiverLifecycle.class);

    private final AeronMediaDriver mediaDriver;
    private final AeronProperties properties;
    private final Path walDir;
    private final QueueBacklogStats queues;

    private volatile SeqReceiver receiver;
    private volatile boolean running;

    public SeqReceiverLifecycle(AeronMediaDriver mediaDriver, AeronProperties properties,
                                Path walDir, QueueBacklogStats queues) {
        this.mediaDriver = mediaDriver;
        this.properties = properties;
        this.walDir = walDir;
        this.queues = queues;
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        if (!properties.embeddedDriver()) {
            // 独立部署时 driver 与 receiver 都在 seq 进程（SeqServerMain）里；业务进程
            // 再启动内嵌 receiver 会让两个订阅者各自收到同一 stream 的全量副本并写两份
            // WAL，2005/2006 查询也会互相串扰。这里只告警，不强制失败，便于隔离测试。
            log.warn("embedded seq receiver is enabled while the seq aeron driver is hosted "
                    + "externally; set app.seq-receiver.enabled=false when running the "
                    + "standalone seq process (SeqServerMain)");
        }
        try {
            receiver = new SeqReceiver(mediaDriver.aeron(), walDir, properties.channel(),
                    properties.seqStreamId(), properties.seqAccountStreamId(),
                    properties.seqAdminStreamId(),
                    properties.seqQueryStreamId(),
                    properties.seqQueryResponseStreamId());
            receiver.start();
            queues.registerSubscription(QueueBacklogStats.AERON_SEQ_FREEZE,
                    receiver.orderAppendSubscription());
            queues.registerSubscription(QueueBacklogStats.AERON_SEQ_SETTLE,
                    receiver.orderAppendSubscription());
            queues.registerSubscription(QueueBacklogStats.AERON_SEQ_ACK,
                    receiver.accountAppendSubscription());
            queues.registerSubscription(QueueBacklogStats.AERON_SEQ_ADMIN,
                    receiver.adminAppendSubscription());
            queues.registerSubscription(QueueBacklogStats.AERON_SEQ_QUERY,
                    receiver.querySubscription());
            queues.registerPublication(QueueBacklogStats.AERON_SEQ_QUERY_RESP,
                    receiver.responsePublication());
            running = true;
            log.debug("embedded seq-receiver started: walDir={}, orderAppendStream={}, "
                            + "accountAppendStream={}, queryStream={}, responseStream={}",
                    walDir, properties.seqStreamId(), properties.seqAccountStreamId(),
                    properties.seqQueryStreamId(), properties.seqQueryResponseStreamId());
        } catch (IOException e) {
            throw new IllegalStateException("failed to start embedded seq-receiver: " + walDir, e);
        }
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        SeqReceiver current = receiver;
        receiver = null;
        if (current != null) {
            current.close();
        }
        log.debug("embedded seq-receiver stopped");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 56;
    }
}
