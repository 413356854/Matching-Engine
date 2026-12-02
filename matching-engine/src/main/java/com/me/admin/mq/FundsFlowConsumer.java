package com.me.admin.mq;

import com.me.admin.service.FundsFlowArchiveService;
import com.me.shared.event.FundsFlowBatch;
import com.me.shared.event.FundsFlowEvent;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

/**
 * 消费资金流水批量消息，把一个处理批次内的全部流水批量写入 QuestDB。
 *
 * <p>consumer 线程自己完成写入：先把批次内所有 record 展开，再按
 * {@link #INSERT_BATCH_SIZE} 行切块；块按最多 {@link #MAX_PIPELINE_CHUNKS} 个一组，
 * 在同一个 Sender 上连续 append + flush。写入<b>不等待 QuestDB ack</b>——帧写入
 * socket 即视为完成，runner 在本方法返回后直接提交输入 offset（写入进度对账后续
 * 单独实现）。
 *
 * <p>本类不做事务去重（原 eventId 窗口已删除），重复消费由源头处理。
 */
@Component
public class FundsFlowConsumer {

    /**
     * 单个 QWP 分块的最大流水数。
     *
     * <p>1M 单实测：12k 行约 1.7MB，是当前最优。放大到服务端 8MiB 帧上限的 90%
     * （52k 行、约 7.5MB）后，QWP send（flushAndGetSequence）每行从 3.3µs 升到
     * 6.3µs，整段 write 6.4→9.7µs/行，funds drain 18.2→21.7s；63k 行帧实测
     * 8.86~9.11MB，超过 advertise 的 8,388,594B，触发
     * {@code BatchTooLargeForCapException}。大帧只减少帧数（289→82），不改善吞吐。
     */
    static final int INSERT_BATCH_SIZE = 12_000;

    /** 同一 Sender 上最多连续 flush 的分块数；限制 Sender 内存缓冲。 */
    static final int MAX_PIPELINE_CHUNKS = 4;

    private final FundsFlowArchiveService archiveService;

    public FundsFlowConsumer(FundsFlowArchiveService archiveService) {
        this.archiveService = archiveService;
    }

    public void onFundsFlow(List<ConsumerRecord<String, FundsFlowBatch>> records) {
        List<List<FundsFlowEvent>> pipeline = new ArrayList<>(MAX_PIPELINE_CHUNKS);
        List<FundsFlowEvent> pending = new ArrayList<>(INSERT_BATCH_SIZE);
        for (ConsumerRecord<String, FundsFlowBatch> record : records) {
            FundsFlowBatch message = record.value();
            if (message == null) {
                continue;
            }
            for (FundsFlowEvent event : message.getMsgList()) {
                pending.add(event);
                if (pending.size() >= INSERT_BATCH_SIZE) {
                    pipeline.add(pending);
                    pending = new ArrayList<>(INSERT_BATCH_SIZE);
                    if (pipeline.size() >= MAX_PIPELINE_CHUNKS) {
                        flushChunks(pipeline);
                        pipeline = new ArrayList<>(MAX_PIPELINE_CHUNKS);
                    }
                }
            }
        }
        if (!pending.isEmpty()) {
            pipeline.add(pending);
        }
        if (!pipeline.isEmpty()) {
            flushChunks(pipeline);
        }
    }

    /** 在同一 Sender 上连续 flush 多帧；不等待服务端 ack。 */
    private void flushChunks(List<List<FundsFlowEvent>> chunks) {
        archiveService.archiveChunks(chunks);
    }
}
