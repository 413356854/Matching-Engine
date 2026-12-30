package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.bootstrap.service.AeronOrderHandler;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AeronOrderHandlerTest {

    @TempDir
    Path tempDir;

    @Test
    void submitReturnsAfterEnqueueWithoutWaitingForOrderResult() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        Aeron aeron = null;
        Subscription orderSubmitWalSubscription = null;
        AeronOrderHandler handler = null;
        try {
            AeronSettings settings = new AeronSettings(
                    aeronDir, "aeron:ipc", SlotStreamTopology.single(1_001, 1_007, 1_002, 1_003));
            aeron = AeronSupport.connect(aeronDir);
            orderSubmitWalSubscription = aeron.addSubscription(
                    settings.channel(), settings.orderSubmitWalStream());
            List<OrderIngressCodec.NewOrder> enqueued = new CopyOnWriteArrayList<>();
            FragmentAssembler assembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> {
                        byte[] payload = new byte[length];
                        buffer.getBytes(offset, payload);
                        enqueued.add((OrderIngressCodec.NewOrder) OrderIngressCodec.decode(payload));
                    });
            handler = AeronOrderHandler.open(aeron, settings, 3_000L);
            // 让本地 publication/subscription 完成连接，避免把连接建立时间算入断言
            Thread.sleep(200L);

            long start = System.nanoTime();
            // Gateway 不再生成 orderId：请求端传入值被清零占位，由 WAL 消费线程赋号。
            OrderResult result = handler.submit(new OrderRequest(
                    999L, 101L, 1, Side.BUY.code(), (byte) 0, 100L, 1L, "async-1", 1L));
            long elapsedMillis = (System.nanoTime() - start) / 1_000_000L;

            assertThat(result.accepted()).isTrue();
            assertThat(result.orderId()).isZero();
            assertThat(result.trades()).isEmpty();
            assertThat(result.status()).isEqualTo(OrderStatus.NEW.code());
            assertThat(elapsedMillis).isLessThan(1_000L);

            // 第二次提交：不会在 Gateway 侧自增 orderId，仍然写 0 占位。
            OrderResult second = handler.submit(new OrderRequest(
                    888L, 102L, 1, Side.SELL.code(), (byte) 0, 101L, 2L, "async-2", 2L));
            assertThat(second.accepted()).isTrue();
            assertThat(second.orderId()).isZero();

            long deadline = System.nanoTime() + 5_000_000_000L;
            while (enqueued.size() < 2 && System.nanoTime() < deadline) {
                orderSubmitWalSubscription.poll(assembler, 16);
                LockSupport.parkNanos(100_000L);
            }
            assertThat(enqueued).hasSize(2);
            assertThat(enqueued.get(0).request().orderId()).isZero();
            assertThat(enqueued.get(0).request().clientOrderId()).isEqualTo("async-1");
            assertThat(enqueued.get(0).request().userId()).isEqualTo(101L);
            assertThat(enqueued.get(1).request().orderId()).isZero();
            assertThat(enqueued.get(1).request().clientOrderId()).isEqualTo("async-2");
            assertThat(enqueued.get(1).request().userId()).isEqualTo(102L);
        } finally {
            if (handler != null) {
                handler.close();
            }
            if (orderSubmitWalSubscription != null) {
                orderSubmitWalSubscription.close();
            }
            if (aeron != null) {
                aeron.close();
            }
            driver.close();
        }
    }
}
