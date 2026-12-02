package com.me.admin.controller;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.me.admin.service.OrderCommandLagService;
import com.me.admin.vo.AdminQueueBacklogView;
import com.me.metrics.QueueBacklogStats;
import java.util.concurrent.ArrayBlockingQueue;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class AdminQueueMonitorControllerTest {

    private static OrderCommandLagService disabledLag() {
        return new OrderCommandLagService(false, "localhost:9092", "1",
                "me.order.commands-batch", "order-command-consumer");
    }

    @Test
    void listsRegisteredQueueDepths() throws Exception {
        QueueBacklogStats stats = new QueueBacklogStats(true);
        ArrayBlockingQueue<Object> fifo = new ArrayBlockingQueue<>(4);
        fifo.add(new Object());
        stats.registerFifo("freeze-sender", fifo);
        MockMvc mvc = MockMvcBuilders
                .standaloneSetup(new AdminQueueMonitorController(stats, disabledLag()))
                .build();

        mvc.perform(get("/api/v1/admin/queues"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].name").value("freeze-sender"))
                .andExpect(jsonPath("$[0].kind").value("fifo"))
                .andExpect(jsonPath("$[0].unit").value("items"))
                .andExpect(jsonPath("$[0].depth").value(1))
                .andExpect(jsonPath("$[0].capacity").value(4))
                .andExpect(jsonPath("$[0].connected").value(true))
                // 开发测试指标不进入管理端监控接口。
                .andExpect(jsonPath("$[0].firstNonEmptyAtMillis").doesNotExist())
                .andExpect(jsonPath("$[0].lastNonEmptyAtMillis").doesNotExist())
                .andExpect(jsonPath("$[0].lastEmptyAtMillis").doesNotExist())
                .andExpect(jsonPath("$[0].publishedPosition").doesNotExist())
                .andExpect(jsonPath("$[0].availableBytes").doesNotExist());
    }

    @Test
    void returnsEmptyListWhenMetricsDisabled() throws Exception {
        QueueBacklogStats stats = new QueueBacklogStats(false);
        stats.registerFifo("freeze-sender", new ArrayBlockingQueue<>(4));
        MockMvc mvc = MockMvcBuilders
                .standaloneSetup(new AdminQueueMonitorController(stats, disabledLag()))
                .build();

        mvc.perform(get("/api/v1/admin/queues"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    void appendsOrderCommandTopicLag() throws Exception {
        QueueBacklogStats stats = new QueueBacklogStats(true);
        OrderCommandLagService lag = new OrderCommandLagService(
                false, "localhost:9092", "1",
                "me.order.commands-batch", "order-command-consumer") {
            @Override
            public boolean enabled() {
                return true;
            }

            @Override
            public AdminQueueBacklogView view() {
                return new AdminQueueBacklogView("me.order.commands-batch", "kafka", "items",
                        12L, -1L, 20L, 1_000L, true, 2_000L);
            }
        };
        MockMvc mvc = MockMvcBuilders
                .standaloneSetup(new AdminQueueMonitorController(stats, lag))
                .build();

        mvc.perform(get("/api/v1/admin/queues"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].name").value("me.order.commands-batch"))
                .andExpect(jsonPath("$[0].kind").value("kafka"))
                .andExpect(jsonPath("$[0].unit").value("items"))
                .andExpect(jsonPath("$[0].depth").value(12))
                .andExpect(jsonPath("$[0].capacity").value(-1))
                .andExpect(jsonPath("$[0].peakDepth").value(20))
                .andExpect(jsonPath("$[0].peakAtMillis").value(1_000))
                .andExpect(jsonPath("$[0].connected").value(true))
                .andExpect(jsonPath("$[0].sampledAtMillis").value(2_000));
    }
}
