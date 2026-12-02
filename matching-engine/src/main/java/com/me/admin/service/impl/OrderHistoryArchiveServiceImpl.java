package com.me.admin.service.impl;

import com.me.admin.repository.OrderHistoryRepository;
import com.me.admin.service.OrderHistoryArchiveService;
import com.me.shared.order.OrderHistoryEvent;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * 委托历史归档实现：按 Kafka poll 批次批量写入 QuestDB。
 */
@Service
public class OrderHistoryArchiveServiceImpl implements OrderHistoryArchiveService {

    private final OrderHistoryRepository repository;
    /** 压测隔离：false 时只消费、不写 QuestDB。 */
    private final boolean archiveEnabled;

    public OrderHistoryArchiveServiceImpl(OrderHistoryRepository repository,
            @Value("${app.questdb.archive.enabled:true}") boolean archiveEnabled) {
        this.repository = repository;
        this.archiveEnabled = archiveEnabled;
    }

    @Override
    public void archiveBatch(List<OrderHistoryEvent> events) {
        if (!archiveEnabled || events.isEmpty()) {
            return;
        }
        repository.insertBatch(events);
    }
}
