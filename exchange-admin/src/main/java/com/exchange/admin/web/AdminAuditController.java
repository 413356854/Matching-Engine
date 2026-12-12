package com.exchange.admin.web;

import com.exchange.admin.service.AuditQueryService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/admin")
public class AdminAuditController {

    private final AuditQueryService auditQueryService;

    public AdminAuditController(AuditQueryService auditQueryService) {
        this.auditQueryService = auditQueryService;
    }

    @GetMapping("/orders")
    public AdminDtos.PageResponse<AdminDtos.OrderAuditView> orders(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return auditQueryService.orders(page, size);
    }

    @GetMapping("/trades")
    public AdminDtos.PageResponse<AdminDtos.TradeAuditView> trades(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return auditQueryService.trades(page, size);
    }

    @GetMapping("/audit-logs")
    public AdminDtos.PageResponse<AdminDtos.AuditLogView> auditLogs(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return auditQueryService.auditLogs(page, size);
    }
}