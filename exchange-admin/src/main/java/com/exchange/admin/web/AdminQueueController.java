package com.exchange.admin.web;

import com.exchange.admin.service.QueueMonitorService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** admin 队列监控接口：查询新队列排布（WAL + 2+2 Slot 队列）的记录数。 */
@RestController
@RequestMapping("/api/admin")
public class AdminQueueController {

    private final QueueMonitorService queueMonitorService;

    public AdminQueueController(QueueMonitorService queueMonitorService) {
        this.queueMonitorService = queueMonitorService;
    }

    /**
     * 聚合查询 WAL/Gateway/Order/Account 的 {@code /queues}：
     * 返回每个服务下全部队列指标，按下单流程排序，包括 Order/Account WAL 入口记录数
     * （如 {@code wal-order-queue-records}）、Slot 累计记录数、Slot Disruptor Ring
     * （{@code wal-order-slot-N-ring}）、Slot writer 待提交批
     * （{@code wal-order-slot-N-writer-pending-records}）、三条水位线当前读数
     * （{@code wal-freeze-ack-watermark-records} / {@code wal-freeze-watermark-records} /
     * {@code wal-settle-watermark-records}）、Order/Account 服务的 pending 队列与
     * Gateway batch HTTP 执行器队列等。
     */
    @GetMapping({"/queues", "/monitor/queues"})
    public AdminDtos.QueueMonitorView queues() {
        return queueMonitorService.snapshot();
    }
}
