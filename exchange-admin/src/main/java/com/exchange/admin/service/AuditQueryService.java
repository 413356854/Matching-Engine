package com.exchange.admin.service;

import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import org.springframework.stereotype.Service;

@Service
public class AuditQueryService {

    private final AdminStores.AuditStore auditStore;

    public AuditQueryService(AdminStores.AuditStore auditStore) {
        this.auditStore = auditStore;
    }

    public AdminDtos.PageResponse<AdminDtos.OrderAuditView> orders(int page, int size) {
        AdminUserService.validatePage(page, size);
        return new AdminDtos.PageResponse<>(
                auditStore.orders(page, size), page, size, auditStore.orderCount());
    }

    public AdminDtos.PageResponse<AdminDtos.TradeAuditView> trades(int page, int size) {
        AdminUserService.validatePage(page, size);
        return new AdminDtos.PageResponse<>(
                auditStore.trades(page, size), page, size, auditStore.tradeCount());
    }

    public AdminDtos.PageResponse<AdminDtos.AuditLogView> auditLogs(int page, int size) {
        AdminUserService.validatePage(page, size);
        return new AdminDtos.PageResponse<>(
                auditStore.auditLogs(page, size), page, size, auditStore.auditLogCount());
    }
}