package com.exchange.history;

import com.exchange.common.history.FundsFlowRecord;
import java.util.List;

/**
 * 账户资金流水的持久化出口。history 模块解析 {@code account-funds-flow-aeron} 批次后调用；
 * 压测模式/未启用 QuestDB 时使用 {@link #NOOP}，只消费队列而不写 QuestDB。
 */
@FunctionalInterface
public interface FundsFlowWriter extends AutoCloseable {

    FundsFlowWriter NOOP = records -> {
    };

    /** 尽力写入：失败由实现自行计数并吞掉（实时订阅直连模式的既有语义）。 */
    void write(List<FundsFlowRecord> records);

    /**
     * 可靠写入：返回 false 表示 QuestDB 暂不可用，数据未落库，调用方可保留批次稍后重试。
     * 默认实现委托 {@link #write(List)} 并视为成功（如 {@link #NOOP}）。
     */
    default boolean tryWrite(List<FundsFlowRecord> records) {
        write(records);
        return true;
    }

    @Override
    default void close() {
    }
}
