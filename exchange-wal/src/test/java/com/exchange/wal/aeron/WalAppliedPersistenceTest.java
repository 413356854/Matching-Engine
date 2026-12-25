package com.exchange.wal.aeron;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryResult;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.consumed.WalAccountAppliedSnapshot;
import com.exchange.wal.consumed.WalConsumedCommit;
import com.exchange.wal.consumed.WalConsumedCommitLog;
import com.exchange.wal.consumed.WalOrderAppliedProgress;
import io.aeron.Aeron;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 所有 Account Slot 的 applied 与全局 consumed 进度在同一份 consumed.commit 记录中恢复；
 * Order 查询仍按旧 API 口径跨 Account Slot 取最大值。
 */
class WalAppliedPersistenceTest {

    @TempDir
    Path tempDir;

    @Test
    void restoresIndependentAccountAppliedFromGlobalCommitAndOrderQueryTakesMaximum()
            throws Exception {
        Path walRoot = tempDir.resolve("wal");
        WalConsumedCommitLog.append(walRoot, new WalConsumedCommit(
                1L,
                List.of(),
                List.of(
                        new WalAccountAppliedSnapshot(1L, List.of(
                                new WalOrderAppliedProgress(0, 7L, 8L),
                                new WalOrderAppliedProgress(1, 0L, 2L))),
                        new WalAccountAppliedSnapshot(2L, List.of(
                                new WalOrderAppliedProgress(0, 11L, 5L),
                                new WalOrderAppliedProgress(1, 3L, 0L))))));
        assertThat(WalConsumedCommitLog.last(walRoot).accountApplied()).hasSize(2);

        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            WalService service = WalService.start(
                    aeron, "aeron:ipc", SlotStreamTopology.defaults(), walRoot, 2);
            try {
                WalConsumedQueryResult order =
                        service.appliedSequences(WalConsumedModel.ORDER_SLOT, 0);
                assertThat(order.sequence(
                        WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ)).isEqualTo(11L);
                assertThat(order.sequence(
                        WalConsumedQueryResult.ORDER_UPDATE_CONSUMED_SEQ)).isEqualTo(8L);

                assertThat(service.appliedSequences(
                        WalConsumedModel.ACCOUNT_SLOT, 0)
                        .sequence(WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ)).isEqualTo(1L);
                assertThat(service.appliedSequences(
                        WalConsumedModel.ACCOUNT_SLOT, 1)
                        .sequence(WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ)).isEqualTo(2L);
            } finally {
                service.close();
            }
            // 重新读取：仍来自同一份全局 commit，不需要旧的 per-slot applied 检查点。
            assertThat(WalConsumedCommitLog.last(walRoot).accountApplied())
                    .extracting(WalAccountAppliedSnapshot::accountAppliedSeq)
                    .containsExactly(1L, 2L);
        } finally {
            driver.close();
        }
    }
}
