package com.exchange.history;

import com.exchange.common.history.TradeHistoryRecord;
import java.util.List;

/**
 * 撮合成交历史的持久化出口。history 模块解析 {@code order-slot-N-trade-aeron} 批次后调用；
 * 压测模式下使用 {@link #NOOP}，只消费队列而不写 QuestDB。
 *
 * <p><b>所有权约定：</b>传入的 {@code records} 列表及其中的 {@link TradeHistoryRecord} 实例
 * 是 history 消费端/归档回放的<b>可复用池化对象</b>，实现方必须在本次调用返回前完成消费
 * （同步编码/写入），不得保存列表或元素引用；返回后调用方会整批回收并原地改写这些实例。
 * 如需持有记录（缓存、异步、测试断言等），请调用 {@link TradeHistoryRecord#copy()} 复制独立实例。</p>
 */
@FunctionalInterface
public interface TradeHistoryWriter extends AutoCloseable {

    TradeHistoryWriter NOOP = records -> {
    };

    /** 尽力写入：失败由实现自行计数并吞掉（实时订阅直连模式的既有语义）。 */
    void write(List<TradeHistoryRecord> records);

    /**
     * 可靠写入：返回 false 表示 QuestDB 暂不可用，数据未落库，调用方可保留批次稍后重试
     * （调用方仅保留 payload 字节，重试时重新解码）。默认实现委托 {@link #write(List)} 并视为成功
     * （如 {@link #NOOP}）。记录实例的所有权约定同 {@link #write(List)}。
     */
    default boolean tryWrite(List<TradeHistoryRecord> records) {
        write(records);
        return true;
    }

    @Override
    default void close() {
    }
}
