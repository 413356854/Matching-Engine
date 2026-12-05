package com.me.order.mq.aeron;

import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 委托模块 freeze-ack（2003）输入队列的开关。
 *
 * <p>默认关闭：快照回放 / 序列号队列同步期间，{@code OrderFreezeAckAeronPoller} 不得从
 * 2003 订阅取元素；就绪开关由序列号模块 {@code SeqQueueService} 在缺口回补完成后统一打开。
 *
 * <p>委托的“产出侧”（2002 freeze / 2004 settle）由 {@code OrderOperationServiceImpl}
 * 在分配 {@code sendFreezeSeq / sendSettleSeq} 前检查同一开关。
 *
 * <p>开关与订阅读取共用 {@code pollMonitor}：poller 每次 poll 前检查；清除队列时先关闭
 * 开关，再在同一把锁内用丢弃 handler 排空订阅，避免与 poll 线程并发访问 Subscription。
 */
@Component
public final class OrderQueueGate {

    private static final Logger log = LoggerFactory.getLogger(OrderQueueGate.class);

    /** 单次 poll 的 fragment 上限；与 OrderFreezeAckAeronPoller 的批量口径一致。 */
    private static final int DRAIN_FRAGMENT_LIMIT = 64;

    private static final FragmentHandler DISCARD = (buffer, offset, length, header) -> {
    };

    private final AtomicBoolean ready = new AtomicBoolean(false);
    private final Object pollMonitor = new Object();

    private volatile Subscription freezeAckSubscription;

    public boolean isReady() {
        return ready.get();
    }

    /** 打开 / 关闭队列开关；关闭后 poller 不再消费，委托也不再产出冻结 / 清算账单。 */
    public void setReady(boolean value) {
        boolean previous = ready.getAndSet(value);
        if (previous != value) {
            log.info("order freeze-ack queue gate {}", value ? "opened" : "closed");
        }
    }

    /** 由 OrderFreezeAckAeronPoller 在订阅创建后注册。 */
    public void bindFreezeAck(Subscription subscription) {
        this.freezeAckSubscription = subscription;
    }

    /** poller 停止时注销，避免清除队列时触碰已关闭的订阅。 */
    public void unbind() {
        freezeAckSubscription = null;
    }

    /** poll 冻结回执队列；开关关闭时立即返回 0，不消费任何 fragment。 */
    public int pollFreezeAck(FragmentHandler handler, int limit) {
        if (!ready.get()) {
            return 0;
        }
        synchronized (pollMonitor) {
            if (!ready.get()) {
                return 0;
            }
            Subscription subscription = freezeAckSubscription;
            return subscription == null ? 0 : subscription.poll(handler, limit);
        }
    }

    /**
     * 丢弃订阅中尚未消费的冻结回执；调用前必须已关闭开关。
     *
     * @return 本次丢弃的 fragment 数
     */
    public int clearQueuedMessages() {
        if (ready.get()) {
            throw new IllegalStateException(
                    "order queue gate must be closed before clearing queued messages");
        }
        synchronized (pollMonitor) {
            int total = 0;
            int discarded;
            do {
                Subscription subscription = freezeAckSubscription;
                discarded = subscription == null
                        ? 0 : subscription.poll(DISCARD, DRAIN_FRAGMENT_LIMIT);
                total += discarded;
            } while (discarded > 0);
            if (total > 0) {
                log.info("order freeze-ack queue cleared: discardedFragments={}", total);
            }
            return total;
        }
    }
}
