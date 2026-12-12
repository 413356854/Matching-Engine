package com.exchange.admin.service;

import com.exchange.admin.web.AdminDtos;
import java.time.Instant;
import org.springframework.stereotype.Service;

/** In-memory shadow status exposed by the admin API (populated by shadow health updates in运维化). */
@Service
public class ShadowStatusService {

    private volatile AdminDtos.ShadowStatusView status = new AdminDtos.ShadowStatusView(
            "DISABLED", 0L, 0L, 0L, 0L, Instant.now().toString());

    public AdminDtos.ShadowStatusView status() {
        return status;
    }

    public void update(AdminDtos.ShadowStatusView status) {
        this.status = status;
    }
}