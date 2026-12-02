package com.me.admin.service.impl;

import com.me.admin.repository.FundsFlowRepository;
import com.me.admin.service.FundsFlowArchiveService;
import com.me.shared.event.FundsFlowEvent;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * 资金流水归档实现：按 Kafka poll 批次批量写入 QuestDB。
 */
@Service
public class FundsFlowArchiveServiceImpl implements FundsFlowArchiveService {

    private final FundsFlowRepository repository;
    /** 压测隔离：false 时只消费、不写 QuestDB。 */
    private final boolean archiveEnabled;

    public FundsFlowArchiveServiceImpl(FundsFlowRepository repository,
            @Value("${app.questdb.archive.enabled:true}") boolean archiveEnabled) {
        this.repository = repository;
        this.archiveEnabled = archiveEnabled;
    }

    @Override
    public void archiveBatch(List<FundsFlowEvent> events) {
        if (!archiveEnabled || events.isEmpty()) {
            return;
        }
        repository.insertBatch(events);
    }

    @Override
    public void archiveChunks(List<List<FundsFlowEvent>> chunks) {
        if (!archiveEnabled || chunks == null || chunks.isEmpty()) {
            return;
        }
        repository.insertChunks(chunks);
    }
}
