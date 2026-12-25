package com.exchange.history;

import java.util.Map;

/**
 * Aeron Archive 回放位点存储（QuestDB {@code aeron_checkpoint} 表）。
 *
 * <p>history 服务启动时按 streamId 载入位点，每成功写入一批历史记录后更新对应行；
 * 重新投递由 QuestDB 历史表的 DEDUP 键保证幂等（at-least-once）。</p>
 */
public interface AeronCheckpointStore extends AutoCloseable {

    /** 读取全部 Stream 的当前位点（streamId → checkpoint）；无记录时返回空 Map。 */
    Map<Integer, AeronCheckpoint> load();

    /**
     * 覆盖写入单个 Stream 的位点。
     *
     * @throws QuestDbException 连接/写入失败时抛出，调用方保留脏位点稍后重试
     */
    void save(AeronCheckpoint checkpoint);

    @Override
    default void close() {
    }
}
