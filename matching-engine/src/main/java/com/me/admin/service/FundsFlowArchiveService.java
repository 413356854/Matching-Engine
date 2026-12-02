package com.me.admin.service;

import com.me.shared.event.FundsFlowEvent;
import java.util.List;

/**
 * 资金流水归档服务：把 Kafka 流水批量写入查询存储。
 */
public interface FundsFlowArchiveService {

    /**
     * 批量归档一个 Kafka poll 批次中的流水。
     *
     * @param events 同一批次的事件，按消费顺序
     */
    void archiveBatch(List<FundsFlowEvent> events);

    /**
     * 归档同一个 poll 批次内已按 {@code INSERT_BATCH_SIZE} 切好的多个分块。
     *
     * <p>默认实现逐块调用 {@link #archiveBatch}；QWP 实现覆盖为在同一 Sender 上
     * 连续 flush 多帧，最后只等一次 ack。
     */
    default void archiveChunks(List<List<FundsFlowEvent>> chunks) {
        for (List<FundsFlowEvent> chunk : chunks) {
            archiveBatch(chunk);
        }
    }

    /** 单条归档便捷方法，等价于只含一条事件的批量归档。 */
    default void archive(FundsFlowEvent event) {
        archiveBatch(List.of(event));
    }
}
