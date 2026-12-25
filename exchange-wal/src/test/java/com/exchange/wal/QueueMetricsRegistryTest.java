package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.wal.metrics.QueueMetrics;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import com.exchange.wal.metrics.QueueSnapshot;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class QueueMetricsRegistryTest {

    @AfterEach
    void clearRegistry() {
        QueueMetricsRegistry.clear();
    }

    @Test
    void snapshotsRegisteredQueuesSortedAndJsonEscapesNames() {
        QueueMetricsRegistry.register(QueueMetrics.of("queue-b", () -> 7L, () -> 10));
        QueueMetricsRegistry.register(QueueMetrics.of("queue-a", () -> 2L, () -> -1));

        List<QueueSnapshot> snapshot = QueueMetricsRegistry.snapshot();
        assertThat(snapshot).extracting(QueueSnapshot::name)
                .containsExactly("queue-a", "queue-b");
        assertThat(snapshot.get(0).utilization()).isEqualTo(-1.0);
        assertThat(snapshot.get(1).utilization()).isEqualTo(0.7);

        String json = QueueMetricsRegistry.json();
        assertThat(json).contains("\"name\":\"queue-a\"")
                .contains("\"size\":2")
                .contains("\"name\":\"queue-b\"")
                .contains("\"size\":7");
    }

    @Test
    void unregisterRemovesQueue() {
        QueueMetrics metric = QueueMetrics.of("queue", () -> 1L, () -> 1);
        QueueMetricsRegistry.register(metric);
        assertThat(QueueMetricsRegistry.snapshot()).hasSize(1);
        QueueMetricsRegistry.unregister("queue");
        assertThat(QueueMetricsRegistry.snapshot()).isEmpty();
    }
}
