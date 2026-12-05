package com.me.account.mq.aeron;

import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 账户模块 freeze / settle 两条输入队列的开关。
 *
 * <p>默认关闭：快照回放 / 序列号队列同步期间，{@code AccountAeronPoller} 不得从
 * 2002（freeze）/ 2004（settle）订阅取元素；就绪开关由序列号模块
 * {@code SeqQueueService} 在缺口回补完成后统一打开。
 *
 * <p>开关与订阅的读取放在同一把 {@code pollMonitor} 上：
 * <ul>
 *   <li>poller 每次 poll 前检查 {@link #isReady()}，关闭时直接返回 0，不消费；</li>
 *   <li>序列号模块清除队列时先关闭开关，再在同一把锁内用丢弃 handler 把订阅中
 *       存量 fragment 全部 poll 掉，避免与业务 poll 线程并发访问 Subscription。</li>
 * </ul>
 *
 * <p>本类只负责“消费侧”的门闩；账户的“产出侧”（2003 冻结回执）由
 * {@code AccountOperationServiceImpl} 在分配 {@code sendFreezeAckSeq} 前检查同一开关。
 */
@Component
public final class AccountQueueGate {

    private static final Logger log = LoggerFactory.getLogger(AccountQueueGate.class);

    /** 单次 poll 的 fragment 上限；与 AccountAeronPoller 的批量口径一致。 */
    private static final int DRAIN_FRAGMENT_LIMIT = 64;

    private static final FragmentHandler DISCARD = (buffer, offset, length, header) -> {
    };

    private final AtomicBoolean ready = new AtomicBoolean(false);
    private final Object pollMonitor = new Object();

    private volatile Subscription freezeSubscription;
    private volatile Subscription settleSubscription;

    public boolean isReady() {
        return ready.get();
    }

    /** 打开 / 关闭队列开关；关闭后 poller 不再消费，账户也不再产出冻结回执。 */
    public void setReady(boolean value) {
        boolean previous = ready.getAndSet(value);
        if (previous != value) {
            log.info("account freeze/settle queue gate {}", value ? "opened" : "closed");
        }
    }

    /** 由 AccountAeronPoller 在订阅创建后注册。 */
    public void bindFreeze(Subscription subscription) {
        this.freezeSubscription = subscription;
    }

    /** 由 AccountAeronPoller 在订阅创建后注册。 */
    public void bindSettle(Subscription subscription) {
        this.settleSubscription = subscription;
    }

    /** poller 停止时注销，避免清除队列时触碰已关闭的订阅。 */
    public void unbind() {
        freezeSubscription = null;
        settleSubscription = null;
    }

    /**
     * poll 冻结队列；开关关闭时立即返回 0，不消费任何 fragment。
     */
    public int pollFreeze(FragmentHandler handler, int limit) {
        if (!ready.get()) {
            return 0;
        }
        synchronized (pollMonitor) {
            if (!ready.get()) {
                return 0;
            }
            Subscription subscription = freezeSubscription;
            return subscription == null ? 0 : subscription.poll(handler, limit);
        }
    }

    /**
     * poll 清算队列；开关关闭时立即返回 0，不消费任何 fragment。
     */
    public int pollSettle(FragmentHandler handler, int limit) {
        if (!ready.get()) {
            return 0;
        }
        synchronized (pollMonitor) {
            if (!ready.get()) {
                return 0;
            }
            Subscription subscription = settleSubscription;
            return subscription == null ? 0 : subscription.poll(handler, limit);
        }
    }

    /**
     * 丢弃两条订阅中尚未消费的消息；调用前必须已关闭开关。
     *
     * <p>与 {@link #pollFreeze} / {@link #pollSettle} 共用 {@code pollMonitor}，
     * 保证 Aeron {@link Subscription} 不会被两个线程同时 poll。
     *
     * @return 本次丢弃的 fragment 数
     */
    public int clearQueuedMessages() {
        if (ready.get()) {
            throw new IllegalStateException(
                    "account queue gate must be closed before clearing queued messages");
        }
        synchronized (pollMonitor) {
            int total = 0;
            int discarded;
            do {
                Subscription freeze = freezeSubscription;
                Subscription settle = settleSubscription;
                discarded = 0;
                if (freeze != null) {
                    discarded += freeze.poll(DISCARD, DRAIN_FRAGMENT_LIMIT);
                }
                if (settle != null) {
                    discarded += settle.poll(DISCARD, DRAIN_FRAGMENT_LIMIT);
                }
                total += discarded;
            } while (discarded > 0);
            if (total > 0) {
                log.info("account freeze/settle queue cleared: discardedFragments={}", total);
            }
            return total;
        }
    }
}
