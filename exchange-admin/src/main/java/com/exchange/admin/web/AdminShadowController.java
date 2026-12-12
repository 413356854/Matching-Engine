package com.exchange.admin.web;

import com.exchange.admin.service.ShadowStatusService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/admin/shadow")
public class AdminShadowController {

    private final ShadowStatusService shadowStatusService;

    public AdminShadowController(ShadowStatusService shadowStatusService) {
        this.shadowStatusService = shadowStatusService;
    }

    @GetMapping("/status")
    public AdminDtos.ShadowStatusView status() {
        return shadowStatusService.status();
    }
}