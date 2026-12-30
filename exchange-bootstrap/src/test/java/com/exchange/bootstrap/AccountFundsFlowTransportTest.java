package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountPartitions;
import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.bootstrap.service.AeronAccountServer;
import com.exchange.bootstrap.service.AeronFundsFlowSink;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.history.FundsFlowRecord;
import com.exchange.common.history.FundsOp;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.common.rpc.FreezeAckBatchRecordCodec;
import com.exchange.common.rpc.FundsFlowBatchCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.common.rpc.SlotWalEnvelope;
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
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Account Slot 资金流水 Aeron 出口验证：
 * 一个入站 WAL 信封产生的全部流水只在批次结束时作为一个 {@link FundsFlowBatchCodec}
 * 批次发到 {@code account-funds-flow-aeron}，并携带 Account Slot 与唯一 eventId。
 */
class AccountFundsFlowTransportTest {

    private static final String CHANNEL = "aeron:ipc";

    @TempDir
    Path tempDir;

    @Test
    void publishesOneFundsFlowBatchPerInboundWalEnvelopeOnTheAeronQueue() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        Aeron aeron = null;
        Publication fundsPublication = null;
        Subscription fundsSubscription = null;
        Subscription replySubscription0 = null;
        Subscription replySubscription1 = null;
        Subscription freezeAckSubscription = null;
        Publication request0 = null;
        Publication request1 = null;
        AeronAccountServer server = null;
        AeronFundsFlowSink[] sinks = null;
        try {
            aeron = AeronSupport.connect(aeronDir);
            AeronSettings settings = new AeronSettings(
                    aeronDir, CHANNEL, SlotStreamTopology.defaults());
            MarketRegistry market = MarketRegistry.of(
                    List.of("BTC", "USDT"), List.of("BTC-USDT"));
            List<FundsFlowBatchCodec.Batch> batches = new ArrayList<>();
            fundsSubscription = aeron.addSubscription(
                    CHANNEL, settings.accountFundsStream());
            List<FreezeAckBatchRecordCodec.Record> freezeAckRecords = new ArrayList<>();
            FragmentAssembler assembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> {
                        byte[] payload = new byte[length];
                        buffer.getBytes(offset, payload);
                        batches.add(FundsFlowBatchCodec.decode(payload));
                    });
            fundsPublication = aeron.addPublication(
                    CHANNEL, settings.accountFundsStream());
            sinks = new AeronFundsFlowSink[2];
            for (int slot = 0; slot < sinks.length; slot++) {
                sinks[slot] = new AeronFundsFlowSink(fundsPublication, slot);
            }
            AeronFundsFlowSink[] slotSinks = sinks;
            AccountPartitions accounts = new AccountPartitions(
                    2, market.accountCount(), slot -> slotSinks[slot]);
            // Account 冻结回执与充值回执需要下游订阅者，避免处理命令时背压等待。
            freezeAckSubscription = aeron.addSubscription(
                    CHANNEL, settings.orderFreezeAckWalStream());
            FragmentAssembler freezeAckAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> {
                        byte[] payload = new byte[length];
                        buffer.getBytes(offset, payload);
                        freezeAckRecords.add(FreezeAckBatchRecordCodec.decode(payload));
                    });
            replySubscription0 = aeron.addSubscription(
                    CHANNEL, settings.accountReplyStream(0));
            replySubscription1 = aeron.addSubscription(
                    CHANNEL, settings.accountReplyStream(1));
            server = AeronAccountServer.start(aeron, settings, accounts, market);

            request0 = aeron.addPublication(CHANNEL, settings.accountRequestStream(0));
            request1 = aeron.addPublication(CHANNEL, settings.accountRequestStream(1));

            // userId 2 -> Account Slot 0；一个信封包含 deposit/freeze/settle/失败 freeze：
            // 成功产生 4 行流水（DEPOSIT、FREEZE、SETTLE 扣冻结、SETTLE 入账）。
            List<byte[]> slot0Commands = List.of(
                    AccountCommandCodec.encodeDeposit(1L, 2L, 1, 10_000L),
                    AccountCommandCodec.encodeFreeze(2L, 9L, 9L, 1, 1, 2_000L),
                    AccountCommandCodec.encodeSettleFill(2L, 5L, 9L, 1, 1_000L, 0, 10L),
                    AccountCommandCodec.encodeFreeze(2L, 10L, 10L, 1, 1, 999_999L));
            offer(request0, SlotWalEnvelope.encodeBatch(0, 1L, slot0Commands));
            awaitBatches(fundsSubscription, assembler,
                    freezeAckSubscription, freezeAckAssembler, batches, 1);
            awaitFreezeAckRecords(
                    freezeAckSubscription, freezeAckAssembler, freezeAckRecords, 1);
            // 本批 4 条命令（含 FREEZE）产出了一个批次序列号 1 的 freeze-ack 批次记录、消费 4 条。
            assertThat(freezeAckRecords).containsExactly(
                    new FreezeAckBatchRecordCodec.Record(0, 1L, 4));

            FundsFlowBatchCodec.Batch first = batches.get(0);
            assertThat(first.slot()).isZero();
            assertThat(first.records()).hasSize(4);
            assertThat(first.records()).extracting(FundsFlowRecord::op).containsExactly(
                    FundsOp.DEPOSIT, FundsOp.FREEZE, FundsOp.SETTLE, FundsOp.SETTLE);
            assertThat(first.records()).extracting(FundsFlowRecord::amount).containsExactly(
                    10_000L, 2_000L, 1_000L, 10L);
            assertThat(first.records()).extracting(FundsFlowRecord::availableAfter).containsExactly(
                    10_000L, 8_000L, 8_000L, 10L);
            assertThat(first.records()).extracting(FundsFlowRecord::frozenAfter).containsExactly(
                    0L, 2_000L, 1_000L, 0L);
            assertThat(first.records().get(0).userId()).isEqualTo(2L);
            assertThat(first.records().get(1).orderId()).isEqualTo(9L);
            assertThat(first.records().get(2).tradeId()).isEqualTo(5L);
            assertThat(first.records()).extracting(FundsFlowRecord::eventId)
                    .containsExactly(1L, 2L, 3L, 4L);
            assertThat(first.records()).allSatisfy(record -> {
                assertThat(record.eventId() >>> 48).isZero(); // slot 0 编码在高 16 位
                assertThat(record.occurredAtMicros()).isPositive();
            });

            // userId 3 -> Account Slot 1；eventId 高 16 位区分 Slot，避免同毫秒跨 Slot 冲突。
            offer(request1, SlotWalEnvelope.encodeBatch(1, 10L, List.of(
                    AccountCommandCodec.encodeDeposit(2L, 3L, 1, 500L))));
            awaitBatches(fundsSubscription, assembler,
                    freezeAckSubscription, freezeAckAssembler, batches, 2);
            awaitFreezeAckRecords(
                    freezeAckSubscription, freezeAckAssembler, freezeAckRecords, 2);
            // 本批只有 DEPOSIT（没有产生 FREEZE_ACK 消息）也同样返回 freeze-ack 批次记录。
            assertThat(freezeAckRecords).containsExactly(
                    new FreezeAckBatchRecordCodec.Record(0, 1L, 4),
                    new FreezeAckBatchRecordCodec.Record(1, 10L, 1));
            FundsFlowBatchCodec.Batch second = batches.get(1);
            assertThat(second.slot()).isEqualTo(1);
            assertThat(second.records()).hasSize(1);
            FundsFlowRecord slot1Record = second.records().get(0);
            assertThat(slot1Record.op()).isEqualTo(FundsOp.DEPOSIT);
            assertThat(slot1Record.userId()).isEqualTo(3L);
            assertThat(slot1Record.eventId() >>> 48).isEqualTo(1L);
            assertThat(slot1Record.eventId()).isEqualTo((1L << 48) | 1L);
            assertThat(slot1Record.eventId()).isNotEqualTo(first.records().get(0).eventId());

            // 带 Order 来源进度的 v4 信封：Account Slot 完成本批后通过 v2 FARC 回传本槽
            // 独立的 insert/update applied，确认 FBRC/SBRC 不再由共享 WAL consumer 推进。
            List<SlotWalEnvelope.SourceProgress> sources = List.of(
                    new SlotWalEnvelope.SourceProgress(
                            1, OrderSlotBatchCodec.Lane.INSERT, 7L),
                    new SlotWalEnvelope.SourceProgress(
                            1, OrderSlotBatchCodec.Lane.UPDATE, 9L));
            offer(request0, SlotWalEnvelope.encodeBatch(
                    0, 2L,
                    List.of(AccountCommandCodec.encodeDeposit(3L, 2L, 1, 1L)),
                    sources));
            awaitBatches(fundsSubscription, assembler,
                    freezeAckSubscription, freezeAckAssembler, batches, 3);
            awaitFreezeAckRecords(
                    freezeAckSubscription, freezeAckAssembler, freezeAckRecords, 3);
            FreezeAckBatchRecordCodec.Record appliedRecord = freezeAckRecords.get(2);
            assertThat(appliedRecord.slot()).isZero();
            assertThat(appliedRecord.sequence()).isEqualTo(2L);
            assertThat(appliedRecord.consumedCount()).isEqualTo(1);
            assertThat(appliedRecord.orderApplied()).containsExactly(
                    new FreezeAckBatchRecordCodec.OrderApplied(1, 7L, 9L));
        } finally {
            if (sinks != null) {
                for (AeronFundsFlowSink sink : sinks) {
                    if (sink != null) {
                        sink.close();
                    }
                }
            }
            if (server != null) {
                server.close();
            }
            closeQuietly(request0);
            closeQuietly(request1);
            closeQuietly(fundsSubscription);
            closeQuietly(replySubscription0);
            closeQuietly(replySubscription1);
            closeQuietly(freezeAckSubscription);
            closeQuietly(fundsPublication);
            closeQuietly(aeron);
            driver.close();
        }
    }

    private static void awaitBatches(
            Subscription subscription, FragmentAssembler assembler,
            Subscription freezeAckSubscription, FragmentAssembler freezeAckAssembler,
            List<FundsFlowBatchCodec.Batch> batches, int expected) {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (System.nanoTime() < deadline) {
            subscription.poll(assembler, 16);
            freezeAckSubscription.poll(freezeAckAssembler, 16);
            if (batches.size() >= expected) {
                return;
            }
            LockSupport.parkNanos(100_000L);
        }
        throw new AssertionError("expected " + expected + " funds-flow batches, got " + batches.size());
    }

    private static void awaitFreezeAckRecords(
            Subscription subscription, FragmentAssembler assembler,
            List<FreezeAckBatchRecordCodec.Record> records, int expected) {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (System.nanoTime() < deadline) {
            subscription.poll(assembler, 16);
            if (records.size() >= expected) {
                return;
            }
            LockSupport.parkNanos(100_000L);
        }
        throw new AssertionError(
                "expected " + expected + " freeze-ack batch records, got " + records.size());
    }

    private static void offer(Publication publication, byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (System.nanoTime() < deadline) {
            long result = publication.offer(buffer, 0, payload.length);
            if (result >= 0L) {
                return;
            }
            if (result == Publication.CLOSED) {
                throw new AssertionError("publication closed");
            }
            LockSupport.parkNanos(100_000L);
        }
        throw new AssertionError("offer timed out");
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // test cleanup
        }
    }
}
