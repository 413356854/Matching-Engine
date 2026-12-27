package com.exchange.common.history;

import java.util.Arrays;

/**
 * {@link OrderHistoryRecord} 复用池（非线程安全）。
 *
 * <p>按批次循环使用：{@link #acquire()} 依次取用实例并原地 {@link OrderHistoryRecord#set}，
 * 一批处理完毕后调用 {@link #reset()} 一次性归还本批全部实例；容量不足时自动扩容。
 * 构造时一次性预分配全部实例（启动期完成），运行期不再分配。</p>
 *
 * <p>每个 Order Slot 的 lane 出站缓冲、每个消费线程各自持有独立实例，不跨线程共享。
 * {@code OrderHistoryRecord} 字段全部为原始类型，池内对象晋升老年代后没有引用字段，
 * 不会产生跨代引用/卡表开销。</p>
 */
public final class OrderHistoryRecordPool {

    private OrderHistoryRecord[] records;
    private int used;

    public OrderHistoryRecordPool(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0: " + capacity);
        }
        records = new OrderHistoryRecord[capacity];
        for (int i = 0; i < capacity; i++) {
            records[i] = new OrderHistoryRecord();
        }
    }

    /** 取用一个可复用记录实例（内容由调用方通过 {@link OrderHistoryRecord#set} 覆盖）。 */
    public OrderHistoryRecord acquire() {
        if (used == records.length) {
            records = Arrays.copyOf(records, records.length * 2);
        }
        OrderHistoryRecord record = records[used];
        if (record == null) {
            record = new OrderHistoryRecord();
            records[used] = record;
        }
        used++;
        return record;
    }

    /** 归还自上次 {@link #reset()} 起取用的全部实例（调用方必须已不再持有/使用这些实例）。 */
    public void reset() {
        used = 0;
    }

    /** 当前批次已取用的实例数。 */
    public int used() {
        return used;
    }

    /** 当前池容量（已预分配实例数，扩容前不变）。 */
    public int capacity() {
        return records.length;
    }
}
