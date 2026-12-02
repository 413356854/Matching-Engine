package com.me.admin.controller;

import com.me.admin.service.OrderCommandLagService;
import com.me.admin.vo.AdminQueueBacklogView;
import com.me.metrics.QueueBacklogStats;
import java.util.ArrayList;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 管理端实时队列监控接口。
 *
 * <p>{@code GET /api/v1/admin/queues} 返回主链路全部已注册队列的当前堆积。
 * {@code kind} 为 {@code aeron / fifo / ring / kafka}，{@code unit} 为 {@code bytes}
 * （Aeron 未消费字节）或 {@code items}（FIFO / Disruptor ring / Kafka lag 条目数）；
 * 每条队列只包含监控页需要的 {@code depth} 当前值、{@code capacity}、
 * {@code peakDepth / peakAtMillis}、{@code connected} 与采样时间。
 * 首次非空 / 最后非空 / 最后排空等时间线属于开发测试指标，不进入本接口。
 *
 * <p>除了 {@link QueueBacklogStats} 注册的进程内队列，还追加一条
 * {@link OrderCommandLagService}：委托命令 topic 的未消费记录数
 * （分区 latest offset − 消费组已提交 offset）。
 *
 * <p>{@link QueueBacklogStats} 不在后台采样：本接口每次调用时读取一次各队列的当前
 * 位置与深度，返回调用时刻的值。{@code app.metrics.queues.enabled=false} 时返回空列表。
 *
 * <p>这是演示用的管理接口，没有鉴权，部署到公网前必须加权限控制。
 */
@RestController
@RequestMapping("/api/v1/admin/queues")
public class AdminQueueMonitorController {

    private final QueueBacklogStats queues;
    private final OrderCommandLagService orderCommandLag;

    public AdminQueueMonitorController(QueueBacklogStats queues,
                                       OrderCommandLagService orderCommandLag) {
        this.queues = queues;
        this.orderCommandLag = orderCommandLag;
    }

    @GetMapping
    public List<AdminQueueBacklogView> list() {
        List<AdminQueueBacklogView> views = new ArrayList<>(queues.view().size() + 1);
        queues.view().forEach(view -> views.add(AdminQueueBacklogView.from(view)));
        if (orderCommandLag.enabled()) {
            views.add(orderCommandLag.view());
        }
        return views;
    }
}
