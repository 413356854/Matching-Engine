package com.me.admin.service.impl;

import com.me.admin.repository.UserTradeRepository;
import com.me.admin.service.UserTradeArchiveService;
import com.me.shared.event.MatchPairEvent;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * 用户成交记录归档实现：按 Kafka poll 批次批量写入 QuestDB。
 */
@Service
public class UserTradeArchiveServiceImpl implements UserTradeArchiveService {

    private final UserTradeRepository repository;
    /** 压测隔离：false 时只消费、不写 QuestDB。 */
    private final boolean archiveEnabled;

    public UserTradeArchiveServiceImpl(UserTradeRepository repository,
            @Value("${app.questdb.archive.enabled:true}") boolean archiveEnabled) {
        this.repository = repository;
        this.archiveEnabled = archiveEnabled;
    }

    @Override
    public void archiveBatch(List<MatchPairEvent> events) {
        if (!archiveEnabled || events.isEmpty()) {
            return;
        }
        repository.insertBatch(events);
    }
}
