package com.me.admin.service.impl;

import com.me.admin.entity.OrderAbnormalRow;
import com.me.admin.repository.OrderAbnormalQueryRepository;
import com.me.admin.service.OrderAbnormalQueryService;
import java.util.List;
import org.springframework.stereotype.Service;

/**
 * 异常订单查询实现：直接委托 QuestDB 访问层。
 */
@Service
public class OrderAbnormalQueryServiceImpl implements OrderAbnormalQueryService {

    private final OrderAbnormalQueryRepository repository;

    public OrderAbnormalQueryServiceImpl(OrderAbnormalQueryRepository repository) {
        this.repository = repository;
    }

    @Override
    public List<OrderAbnormalRow> list(Long userId, String symbol, int limit) {
        return repository.find(userId, symbol, limit);
    }
}
