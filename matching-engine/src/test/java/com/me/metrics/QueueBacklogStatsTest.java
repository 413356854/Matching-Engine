package com.me.metrics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.ArrayBlockingQueue;
import org.junit.jupiter.api.Test;

/** FIFO 队列堆积与峰值基线。Aeron / ring 需要真实 driver，这里只覆盖通用采样路径。 */
class QueueBacklogStatsTest {

    @Test
    void fifoDepthTracksAndResetKeepsBaselinedPeak() {
        QueueBacklogStats stats = new QueueBacklogStats(true);
        ArrayBlockingQueue<String> queue = new ArrayBlockingQueue<>(4);
        stats.registerFifo("freeze-sender", queue);
        queue.add("a");
        queue.add("b");

        QueueBacklogStats.QueueBacklogView view = only(stats);
        assertEquals("fifo", view.kind());
        assertEquals("items", view.unit());
        assertEquals(2L, view.depth());
        assertEquals(4L, view.capacity());
        assertTrue(view.connected());

        queue.clear();
        stats.reset();
        QueueBacklogStats.QueueBacklogView reset = only(stats);
        assertEquals(0L, reset.depth());
        assertEquals(0L, reset.peakDepth());

        queue.add("c");
        queue.add("d");
        queue.add("e");
        QueueBacklogStats.QueueBacklogView peak = only(stats);
        assertEquals(3L, peak.depth());
        assertEquals(3L, peak.peakDepth());
    }

    @Test
    void disabledStatsReturnsNoViews() {
        QueueBacklogStats stats = new QueueBacklogStats(false);
        stats.registerFifo("freeze-sender", new ArrayBlockingQueue<>(1));

        assertTrue(stats.view().isEmpty());
    }

    private static QueueBacklogStats.QueueBacklogView only(QueueBacklogStats stats) {
        assertEquals(1, stats.view().size());
        return stats.view().get(0);
    }
}
