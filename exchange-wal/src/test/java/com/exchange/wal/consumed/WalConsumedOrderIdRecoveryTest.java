package com.exchange.wal.consumed;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.market.Side;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalReader;
import com.exchange.wal.MessageWalWriter;
import com.exchange.wal.WalBatchRecord;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * WAL 启动恢复扫描已提交前缀内 ORDER_INSERT 帧的 NEW_ORDER 最大 orderId：
 * 只统计已提交的 INSERT 帧（忽略 UPDATE 帧与未提交尾部），供订单号生成器重启续号。
 */
class WalConsumedOrderIdRecoveryTest {

    private static final WalBatchRecord.TypeSource INSERT =
            WalBatchRecord.TypeSource.ORDER_INSERT;
    private static final WalBatchRecord.TypeSource UPDATE =
            WalBatchRecord.TypeSource.ORDER_UPDATE;

    @TempDir
    Path tempDir;

    @Test
    void returnsMaxOrderIdFromCommittedInsertPrefixAndIgnoresUpdateAndUncommittedTail()
            throws Exception {
        Path root = tempDir.resolve("wal-order-id");
        // slot 0：seq1 INSERT(5)、seq2 INSERT(12)、seq3 UPDATE(内含 NEW_ORDER 500 不统计)、
        //         seq4 INSERT(999，未提交尾部)。
        try (MessageWalWriter writer =
                new MessageWalWriter(root, MessageWalKind.ORDER, 0, 1_000)) {
            writer.appendBatch(WalBatchRecord.of(
                    1L, 0, INSERT, List.of(newOrderPayload(5L))));
            writer.appendBatch(WalBatchRecord.of(
                    2L, 0, INSERT, List.of(newOrderPayload(12L))));
            writer.appendBatch(WalBatchRecord.of(
                    3L, 0, UPDATE, List.of(newOrderPayload(500L))));
            writer.appendBatch(WalBatchRecord.of(
                    4L, 0, INSERT, List.of(newOrderPayload(999L))));
            writer.commit();
        }
        // slot 1：seq1 INSERT(7)，已提交。
        try (MessageWalWriter writer =
                new MessageWalWriter(root, MessageWalKind.ORDER, 1, 1_000)) {
            writer.appendBatch(WalBatchRecord.of(
                    1L, 1, INSERT, List.of(newOrderPayload(7L))));
            writer.commit();
        }
        WalConsumedCommit commit = new WalConsumedCommit(
                1L,
                List.of(
                        new WalConsumedProgress(0, INSERT, 2L),
                        new WalConsumedProgress(0, UPDATE, 3L),
                        new WalConsumedProgress(1, INSERT, 1L)),
                List.of(),
                List.of(0L, 0L),
                List.of());

        long maxOrderId = WalConsumedStartup.truncateToCommitted(root, commit, 2, 0);

        assertThat(maxOrderId).isEqualTo(12L);
        assertThat(new MessageWalReader(root, MessageWalKind.ORDER, 0)
                .readFile(com.exchange.wal.MessageWalFiles.files(
                        root, MessageWalKind.ORDER, 0).get(0).path()).batches())
                .extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L, 3L);
        assertThat(new MessageWalReader(root, MessageWalKind.ORDER, 1)
                .readFile(com.exchange.wal.MessageWalFiles.files(
                        root, MessageWalKind.ORDER, 1).get(0).path()).batches())
                .extracting(WalBatchRecord::sequence)
                .containsExactly(1L);
    }

    @Test
    void returnsZeroWhenNoCommittedNewOrderExists() throws Exception {
        Path root = tempDir.resolve("wal-order-id-empty");
        try (MessageWalWriter writer =
                new MessageWalWriter(root, MessageWalKind.ORDER, 0, 1_000)) {
            writer.appendBatch(WalBatchRecord.of(
                    1L, 0, INSERT, List.of(newOrderPayload(77L))));
            writer.commit();
        }
        // 提交边界为 0：未提交尾部全部删除，返回 0。
        WalConsumedCommit commit = new WalConsumedCommit(
                1L,
                List.of(new WalConsumedProgress(0, INSERT, 0L)),
                List.of(),
                List.of(0L),
                List.of());
        assertThat(WalConsumedStartup.truncateToCommitted(root, commit, 1, 0)).isZero();
        assertThat(com.exchange.wal.MessageWalFiles.files(
                root, MessageWalKind.ORDER, 0)).isEmpty();
    }

    private static byte[] newOrderPayload(long orderId) {
        return OrderIngressCodec.encodeNewOrder(1_000L + orderId, new OrderRequest(
                orderId, 101L, 1, Side.BUY.code(), (byte) 0,
                100L, 5L, "c-" + orderId, 1L));
    }
}
