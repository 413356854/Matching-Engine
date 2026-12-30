package com.exchange.wal.aeron;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.market.Side;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.common.routing.SlotRouter;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * WAL 订单号自增生成器：Gateway 以 0 占位，WAL 单线程消费时随 WAL 序列赋号并原地写回
 * NEW_ORDER；重启后从已提交 WAL 前缀的最大 orderId 继续自增（不回绕、不重复）。
 */
class WalOrderIdGeneratorTest {

    private static final String CHANNEL = "aeron:ipc";
    private static final int SYMBOL = 1;

    @TempDir
    Path tempDir;

    @Test
    void assignsMonotonicUniqueOrderIdsAndContinuesAfterRestart() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        Path walRoot = tempDir.resolve("wal-order-id-generator");
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        int slot = SlotRouter.orderSlotByPair(SYMBOL, topology.orderSlotCount());
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            List<OrderIngressCodec.NewOrder> received = new CopyOnWriteArrayList<>();
            Subscription[] insertSubscriptions = new Subscription[topology.orderSlotCount()];
            FragmentAssembler assembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> {
                        byte[] payload = new byte[length];
                        buffer.getBytes(offset, payload);
                        // 下游收到的是 Order Slot 批次信封；解出消息验证 orderId 在原偏移被 WAL 原地改写
                        for (OrderIngressCodec.Message message
                                : OrderSlotBatchCodec.decodeMessages(payload).messages()) {
                            received.add((OrderIngressCodec.NewOrder) message);
                        }
                    });
            for (int i = 0; i < insertSubscriptions.length; i++) {
                insertSubscriptions[i] = aeron.addSubscription(
                        CHANNEL, topology.orderInsertStream(i));
            }
            try {
                WalService first = WalService.start(aeron, CHANNEL, topology, walRoot, 4);
                try (Publication submit = aeron.addPublication(
                        CHANNEL, topology.orderSubmitWalStream())) {
                    awaitConnected(submit);
                    offer(submit, newOrderPayload(0L, "c-1"));
                    offer(submit, newOrderPayload(0L, "c-2"));
                    offer(submit, newOrderPayload(0L, "c-3"));
                    awaitMessages(insertSubscriptions, assembler, received, 3);
                    assertThat(received).extracting(m -> m.request().orderId())
                            .containsExactly(1L, 2L, 3L);
                    assertThat(received).extracting(m -> m.request().clientOrderId())
                            .containsExactly("c-1", "c-2", "c-3");
                    awaitDistributed(first, slot, 1L, 5_000L);
                } finally {
                    first.close();
                }

                // 重启：从已提交 WAL 前缀恢复最大 orderId=3，下一单从 4 继续。
                WalService restarted = WalService.start(aeron, CHANNEL, topology, walRoot, 4);
                try {
                    received.clear();
                    try (Publication submit = aeron.addPublication(
                            CHANNEL, topology.orderSubmitWalStream())) {
                        awaitConnected(submit);
                        offer(submit, newOrderPayload(0L, "c-4"));
                        awaitMessages(insertSubscriptions, assembler, received, 1);
                        assertThat(received).singleElement().satisfies(message -> {
                            assertThat(message.request().orderId()).isEqualTo(4L);
                            assertThat(message.request().clientOrderId()).isEqualTo("c-4");
                        });
                    }
                } finally {
                    restarted.close();
                }
            } finally {
                for (Subscription subscription : insertSubscriptions) {
                    if (subscription != null) {
                        subscription.close();
                    }
                }
            }
        } finally {
            driver.close();
        }
    }

    private static byte[] newOrderPayload(long orderId, String clientOrderId) {
        return OrderIngressCodec.encodeNewOrder(9_000L + orderId, new OrderRequest(
                orderId, 101L, SYMBOL, Side.BUY.code(), (byte) 0,
                100L, 5L, clientOrderId, 1L));
    }

    private static void awaitConnected(Publication publication) {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (!publication.isConnected() && System.nanoTime() < deadline) {
            LockSupport.parkNanos(1_000_000L);
        }
        assertThat(publication.isConnected()).isTrue();
    }

    private static void offer(Publication publication, byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (true) {
            long result = publication.offer(buffer, 0, payload.length);
            if (result >= 0L) {
                return;
            }
            if (result == Publication.CLOSED || System.nanoTime() > deadline) {
                throw new IllegalStateException("offer failed: " + result);
            }
            LockSupport.parkNanos(100_000L);
        }
    }

    private static void awaitMessages(
            Subscription[] subscriptions,
            FragmentAssembler assembler,
            List<OrderIngressCodec.NewOrder> received,
            int expected) {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (received.size() < expected && System.nanoTime() < deadline) {
            for (Subscription subscription : subscriptions) {
                subscription.poll(assembler, 64);
            }
            if (received.size() >= expected) {
                break;
            }
            LockSupport.parkNanos(200_000L);
        }
        assertThat(received).hasSize(expected);
    }

    private static void awaitDistributed(
            WalService service, int slot, long expectedSequence, long timeoutMillis) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (service.distributedSequence(WalConsumedModel.ORDER_SLOT, slot)
                < expectedSequence && System.nanoTime() < deadline) {
            LockSupport.parkNanos(1_000_000L);
        }
        assertThat(service.distributedSequence(WalConsumedModel.ORDER_SLOT, slot))
                .isGreaterThanOrEqualTo(expectedSequence);
    }
}
