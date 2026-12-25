package com.exchange.admin.web;

import com.exchange.admin.service.LiveOrderQueryService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 后台实时当前委托查询（Order 服务内存索引，区别于 MySQL 审计查询）。 */
@RestController
@RequestMapping("/api/admin/orders")
public class AdminOrderController {

    private final LiveOrderQueryService liveOrderQueryService;

    public AdminOrderController(LiveOrderQueryService liveOrderQueryService) {
        this.liveOrderQueryService = liveOrderQueryService;
    }

    /**
     * 查询交易对/用户的当前委托列表。
     *
     * @param symbol 交易对（如 BTC-USDT，可空表示全部交易对）
     * @param userId 用户 ID（可空；后端管理可查任意用户，前端用户接口传自身 userId）
     * @param status 状态过滤，逗号分隔；ACTIVE=当前全部状态，空/ALL=不过滤
     */
    @GetMapping("/live")
    public AdminDtos.PageResponse<AdminDtos.LiveOrderView> live(
            @RequestParam(required = false) String symbol,
            @RequestParam(required = false) Long userId,
            @RequestParam(required = false) String status,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return liveOrderQueryService.liveOrders(symbol, userId, status, page, size);
    }
}
