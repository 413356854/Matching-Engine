package com.me.order.service;

import java.util.List;
import java.util.concurrent.locks.ReentrantLock;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 委托模块外部入口的入口锁：下单按 topic 分区拆分，撤单保持单锁。
 *
 * <p>入口锁与模块批次锁（{@link OrderSymbolLocks}，按 symbol + insert/update 维度分组）
 * 是两把不同的锁：
 * <ul>
 *   <li>入口 consumer 在进入 {@code OrderOperationService.executeCommands} /
 *       {@code executeCancels} 时先获取入口锁，再获取本批 symbol 的批次锁；</li>
 *   <li>下单锁按 {@code me.order.commands-batch} 的分区拆分：每个 consumer 只拿本批
 *       输入所在分区的锁，不同分区（不同 consumer）不再互相串行；</li>
 *   <li>冻结回执等内部链路只获取对应 symbol 的 update 锁，不获取入口锁，因此快照持有
 *       入口锁等待内部链路排空时不会把内部级联也堵死。</li>
 * </ul>
 *
 * <p>获取顺序固定为「入口锁 → symbol 批次锁（升序）」。下单 consumer 按分区升序取
 * 本批入口锁；快照按 {@code placementLocks[0..N-1] → cancelLock → accountEntryLock →
 * accountLock → 全部 symbol insert 锁 → 全部 symbol update 锁} 的顺序获取，两者顺序一致，
 * 避免锁环。
 *
 * <p>锁数量由 {@code app.kafka.topic.partitions}（下单 topic 分区数）初始化；
 * 实际分区号超出配置时按取模兜底，保证不会数组越界。
 */
@Component
public class OrderEntryLocks {

    /** 下单入口（{@code me.order.commands-batch}），一个分区一把公平锁。 */
    private final ReentrantLock[] placementLocks;

    /** 撤单入口（{@code me.order.cancels-batch}）。 */
    private final ReentrantLock cancelLock = new ReentrantLock(true);

    public OrderEntryLocks(
            @Value("${app.kafka.topic.partitions:8}") int placementPartitions) {
        int count = Math.max(1, placementPartitions);
        this.placementLocks = new ReentrantLock[count];
        for (int index = 0; index < count; index++) {
            this.placementLocks[index] = new ReentrantLock(true);
        }
    }

    /** 供 {@code OrderOperationServiceImpl} 按本批输入的分区取锁。 */
    public ReentrantLock placementLock(int partition) {
        return placementLocks[Math.floorMod(partition, placementLocks.length)];
    }

    /** 供快照按分区升序获取全部下单入口锁。 */
    public List<ReentrantLock> placementLocks() {
        return List.of(placementLocks);
    }

    /** 供 {@code OrderOperationServiceImpl} 使用。 */
    public ReentrantLock cancelLock() {
        return cancelLock;
    }
}
