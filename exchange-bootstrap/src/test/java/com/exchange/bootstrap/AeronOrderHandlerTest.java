package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.bootstrap.service.AeronOrderHandler;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import io.aeron.Aeron;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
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
            handler = AeronOrderHandler.open(aeron, settings, 3_000L);
            // 让本地 publication/subscription 完成连接，避免把连接建立时间算入断言
            Thread.sleep(200L);

            long start = System.nanoTime();
            // 请求端传入的 orderId 被忽略，系统从序列号 1 开始分配。
            OrderResult result = handler.submit(new OrderRequest(
                    999L, 101L, 1, Side.BUY.code(), (byte) 0, 100L, 1L, "async-1", 1L));
            long elapsedMillis = (System.nanoTime() - start) / 1_000_000L;

            assertThat(result.accepted()).isTrue();
            assertThat(result.orderId()).isEqualTo(1L);
            assertThat(result.trades()).isEmpty();
            assertThat(result.status()).isEqualTo(OrderStatus.NEW.code());
            assertThat(elapsedMillis).isLessThan(1_000L);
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
