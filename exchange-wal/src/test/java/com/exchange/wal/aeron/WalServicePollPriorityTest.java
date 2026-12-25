package com.exchange.wal.aeron;

import static org.assertj.core.api.Assertions.assertThat;

import io.aeron.logbuffer.FragmentHandler;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** WAL 入口消费线程的双队列优先级轮询：Order 每轮各 500，Account settle 1024 / freeze 330。 */
class WalServicePollPriorityTest {

    private static final FragmentHandler NOOP_HANDLER = (buffer, offset, length, header) -> {
    };

    @Test
    void pollsPriorityQueueThenSecondaryQueueWithSettlePollFragmentLimit() {
        List<String> calls = new ArrayList<>();
        WalService.FragmentPoller priority = poller("priority", 600, calls);
        WalService.FragmentPoller secondary = poller("secondary", 17, calls);

        int fragments = WalService.pollPriority(priority, secondary, NOOP_HANDLER);

        assertThat(fragments).isEqualTo(617);
        assertThat(calls).containsExactly("priority:390", "secondary:390");
    }

    @Test
    void stillPollsSecondaryQueueWhenPriorityQueueIsEmpty() {
        List<String> calls = new ArrayList<>();
        WalService.FragmentPoller priority = poller("priority", 0, calls);
        WalService.FragmentPoller secondary = poller("secondary", 1_024, calls);

        int fragments = WalService.pollPriority(priority, secondary, NOOP_HANDLER);

        assertThat(fragments).isEqualTo(1_024);
        assertThat(calls).containsExactly("priority:390", "secondary:390");
    }

    @Test
    void orderPollsFreezeAckThenSubmitWithTenThousandFragmentLimitEach() {
        List<String> calls = new ArrayList<>();
        WalService.FragmentPoller freezeAck = poller("freezeAck", 500, calls);
        WalService.FragmentPoller submit = poller("submit", 500, calls);
        FragmentHandler ackHandler = NOOP_HANDLER;
        FragmentHandler submitHandler = NOOP_HANDLER;

        int fragments = WalService.pollPriority(
                freezeAck, submit, ackHandler, submitHandler,
                WalService.ORDER_POLL_FRAGMENTS);

        assertThat(fragments).isEqualTo(1_000);
        assertThat(calls).containsExactly("freezeAck:10000", "submit:10000");
        assertThat(WalService.ORDER_POLL_FRAGMENTS).isEqualTo(10_000);
    }

    @Test
    void watermarkDefaultsAndReserveConstants() {
        assertThat(WalService.DEFAULT_FREEZE_WATERMARK).isEqualTo(40_000);
        assertThat(WalService.DEFAULT_FREEZE_ACK_WATERMARK).isEqualTo(25_000);
        assertThat(WalService.DEFAULT_SETTLE_WATERMARK).isEqualTo(25_000);
        assertThat(WalService.WATERMARK_RESERVE_RECORDS).isEqualTo(10_000);
        assertThat(WalService.FREEZE_WATERMARK_RESERVE_RECORDS).isEqualTo(10_000);
        assertThat(WalService.FREEZE_ACK_WATERMARK_RESERVE_RECORDS).isEqualTo(10_000);
        assertThat(WalService.SETTLE_WATERMARK_RESERVE_RECORDS).isEqualTo(10_000);
        assertThat(WalService.POLL_FRAGMENTS).isEqualTo(390);
        assertThat(WalService.POLL_MAX_BATCHES).isEqualTo(10);
        assertThat(WalService.BATCH_MAX_RECORDS).isEqualTo(1_000);
        assertThat(WalService.DEFAULT_BATCH_RECORDS).isEqualTo(WalService.BATCH_MAX_RECORDS);
        assertThat(WalService.FREEZE_POLL_FRAGMENTS).isEqualTo(330);
        assertThat(WalService.ORDER_POLL_FRAGMENTS).isEqualTo(10_000);
    }

    @Test
    void settleWatermarkReservesTenThousandAndRollsBackWhenInsufficient() {
        AtomicInteger watermark = new AtomicInteger(9_999);
        assertThat(WalService.tryReserveWatermark(
                watermark, WalService.SETTLE_WATERMARK_RESERVE_RECORDS)).isFalse();
        assertThat(watermark.get()).isEqualTo(9_999);

        watermark.set(10_000);
        assertThat(WalService.tryReserveWatermark(
                watermark, WalService.SETTLE_WATERMARK_RESERVE_RECORDS)).isTrue();
        assertThat(watermark.get()).isZero();
        // 消费 300 条：返还 9,700 条超占位，净扣 300。
        WalService.refundWatermark(
                watermark, WalService.SETTLE_WATERMARK_RESERVE_RECORDS, 300);
        assertThat(watermark.get()).isEqualTo(9_700);
        // 没有消息时全额返还。
        WalService.refundWatermark(
                watermark, WalService.SETTLE_WATERMARK_RESERVE_RECORDS, 0);
        assertThat(watermark.get()).isEqualTo(19_700);
        // 实际消费超过占位数时以负差额补扣，净扣减仍等于实际消费条数。
        assertThat(WalService.tryReserveWatermark(
                watermark, WalService.SETTLE_WATERMARK_RESERVE_RECORDS)).isTrue();
        WalService.refundWatermark(
                watermark, WalService.SETTLE_WATERMARK_RESERVE_RECORDS, 12_000);
        assertThat(watermark.get()).isEqualTo(7_700);
    }

    private static WalService.FragmentPoller poller(
            String name, int fragments, List<String> calls) {
        return (handler, fragmentLimit) -> {
            calls.add(name + ":" + fragmentLimit);
            return fragments;
        };
    }
}
