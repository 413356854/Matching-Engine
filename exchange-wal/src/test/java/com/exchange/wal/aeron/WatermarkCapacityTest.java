package com.exchange.wal.aeron;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.rpc.AccountCommandBatchCodec;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.common.rpc.SlotWalEnvelope;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * 水位初值的独立容量测算：按 8 MiB IPC term buffer 的发布窗口（term/2 = 4 MiB）换算成
 * “满 1000 条批次”的记录数，再向下取整。
 *
 * <p>Aeron IPC 的发布窗口 {@code producerWindowLength(termLength, 0)} = termLength / 2
 * （{@code ipcPublicationTermWindowLength} 默认 0），即 8,388,608 / 2 = 4,194,304 字节。
 * 默认 IPC 的 {@code maxPayloadLength = 1376}、{@code MTU/frame = 1408} 字节、frame 32 字节
 * 对齐，不随 term 长度变化（1000 条 newOrder 批次 89,088 字节，1000 条 FREEZE 的账户批次
 * 46,080 字节，均为按批次级 sequence/无逐条记录序列号格式重新计算的
 * {@code Publication.position()} 前进量）。</p>
 */
class WatermarkCapacityTest {

    /** 8 MiB IPC term buffer 的发布窗口容量 = termLength / 2。 */
    private static final long QUEUE_CAPACITY_BYTES =
            WalMediaDriver.DEFAULT_IPC_TERM_BUFFER_LENGTH / 2L;
    private static final int MAX_PAYLOAD_BYTES = 1_376;
    private static final int FRAME_HEADER_BYTES = 32;
    private static final int FRAME_ALIGNMENT = 32;
    private static final int RECORDS_PER_BATCH = 1_000;

    @Test
    void derivesFreezeWatermarkFromQueueMemoryAndRoundsDown() {
        assertThat(WalMediaDriver.DEFAULT_IPC_TERM_BUFFER_LENGTH)
                .isEqualTo(8 * 1024 * 1024);
        assertThat(QUEUE_CAPACITY_BYTES).isEqualTo(4_194_304L);

        byte[] insertBatch = encodeThousandNewOrders();
        assertThat(insertBatch.length).isEqualTo(87_023);
        long insertFrameBytes = aeronWireBytes(insertBatch.length);
        assertThat(insertFrameBytes).isEqualTo(89_088);

        long insertBatches = QUEUE_CAPACITY_BYTES / insertFrameBytes;
        long insertRecords = insertBatches * RECORDS_PER_BATCH;
        assertThat(insertBatches).isEqualTo(47);
        assertThat(insertRecords).isEqualTo(47_000);

        // 水位默认值仍取 4w：低于 47,000 的容量上界，留出批次边界余量。
        assertThat(WalService.DEFAULT_FREEZE_WATERMARK).isEqualTo(40_000);
        assertThat(WalService.DEFAULT_FREEZE_WATERMARK)
                .isLessThanOrEqualTo((int) insertRecords);
        assertThat(WalService.WATERMARK_RESERVE_RECORDS).isEqualTo(10_000);
        assertThat(WalService.FREEZE_WATERMARK_RESERVE_RECORDS).isEqualTo(10_000);
        assertThat(WalService.DEFAULT_FREEZE_WATERMARK)
                .isGreaterThan(WalService.FREEZE_WATERMARK_RESERVE_RECORDS);
    }

    @Test
    void freezeWalMemoryConvertedToRecordsIsLargerThanFreezeWatermark()
        throws Exception {
        List<byte[]> commands = thousandFreezeCommands();
        byte[] freezeBatch = AccountCommandBatchCodec.encode(
                commands, new AccountCommandBatchCodec.Source(
                        0, OrderSlotBatchCodec.Lane.INSERT, 1L));
        assertThat(freezeBatch.length).isEqualTo(45_023);
        long freezeFrameBytes = aeronWireBytes(freezeBatch.length);
        assertThat(freezeFrameBytes).isEqualTo(46_080);

        long freezeBatches = QUEUE_CAPACITY_BYTES / freezeFrameBytes;
        long freezeRecords = freezeBatches * RECORDS_PER_BATCH;
        assertThat(freezeBatches).isEqualTo(91);
        assertThat(freezeRecords).isEqualTo(91_000);
        // freeze aeron 水位 4w < account-freeze-wal 的 9.1w 容量，冻结账单放得下。
        assertThat(WalService.DEFAULT_FREEZE_WATERMARK)
                .isLessThan((int) freezeRecords);
        assertThat(WalService.DEFAULT_FREEZE_ACK_WATERMARK)
                .isLessThanOrEqualTo((int) freezeRecords);
    }

    @Test
    void freezeAckWatermarkLeavesSettleRoomInAccountSlotQueue() {
        byte[] envelope = SlotWalEnvelope.encodeBatch(
                0, 0L, thousandFreezeCommands(),
                List.of(
                        new SlotWalEnvelope.SourceProgress(
                                0, OrderSlotBatchCodec.Lane.INSERT, 1L),
                        new SlotWalEnvelope.SourceProgress(
                                1, OrderSlotBatchCodec.Lane.INSERT, 1L)));
        assertThat(envelope.length).isEqualTo(45_052);
        long envelopeFrameBytes = aeronWireBytes(envelope.length);
        assertThat(envelopeFrameBytes).isEqualTo(46_112);

        long batches = QUEUE_CAPACITY_BYTES / envelopeFrameBytes;
        long records = batches * RECORDS_PER_BATCH;
        assertThat(batches).isEqualTo(90);
        assertThat(records).isEqualTo(90_000);

        // 旧参数 20w 占 account-freeze-wal 728,000 条约 27.5%；按新窗口 90,000 条同比例
        // 换算为 25,000，对应单 Account Slot（同为 91,000 条）留出余量给 settle。
        assertThat(WalService.DEFAULT_FREEZE_ACK_WATERMARK).isEqualTo(25_000);
        assertThat(WalService.DEFAULT_FREEZE_ACK_WATERMARK)
                .isLessThanOrEqualTo((int) records);
        assertThat(WalService.FREEZE_ACK_WATERMARK_RESERVE_RECORDS).isEqualTo(10_000);
        assertThat(WalService.DEFAULT_FREEZE_ACK_WATERMARK)
                .isGreaterThan(WalService.FREEZE_ACK_WATERMARK_RESERVE_RECORDS);
        // settle aeron 水位沿用同一 2.5w 量与统一 1w 条占位粒度，小于单 Account Slot 容量。
        assertThat(WalService.DEFAULT_SETTLE_WATERMARK).isEqualTo(25_000);
        assertThat(WalService.SETTLE_WATERMARK_RESERVE_RECORDS).isEqualTo(10_000);
        assertThat(WalService.DEFAULT_SETTLE_WATERMARK)
                .isLessThanOrEqualTo((int) records);
        assertThat(WalService.DEFAULT_SETTLE_WATERMARK)
                .isGreaterThan(WalService.SETTLE_WATERMARK_RESERVE_RECORDS);
    }

    @Test
    void derivesPollFragmentLimitsFromTenThousandRecordBatches() {
        assertThat(WalService.WATERMARK_RESERVE_RECORDS).isEqualTo(10_000);
        assertThat(WalService.FREEZE_WATERMARK_RESERVE_RECORDS).isEqualTo(10_000);
        assertThat(WalService.FREEZE_ACK_WATERMARK_RESERVE_RECORDS).isEqualTo(10_000);
        assertThat(WalService.SETTLE_WATERMARK_RESERVE_RECORDS).isEqualTo(10_000);

        // account-settle-wal（3101）承载 update 线程合批的 Release + SETTLE_FILL：
        // 1000 条 SETTLE_FILL 批次 53,010 字节 → 39 fragment/批；
        // 1000 条 Release 批次 33,010 字节 → 24 fragment/批，是记录密度最高的批次。
        List<AccountCommandCodec.Command> fills = new ArrayList<>();
        for (int i = 0; i < RECORDS_PER_BATCH; i++) {
            fills.add(new AccountCommandCodec.SettleFill(
                    101L + (i % 12), 68_690_731_000_000L + i, 68_690_731_000_000L + i,
                    0, 100L, 1, 100L));
        }
        AccountCommandBatchCodec.Source updateSource = new AccountCommandBatchCodec.Source(
                0, OrderSlotBatchCodec.Lane.UPDATE, 1L);
        byte[] settleBatch = AccountCommandBatchCodec.encodeSettleCommands(fills, updateSource);
        assertThat(settleBatch.length).isEqualTo(53_023);
        assertThat(fragments(settleBatch.length)).isEqualTo(39);

        List<AccountCommandCodec.Command> releases = new ArrayList<>();
        for (int i = 0; i < RECORDS_PER_BATCH; i++) {
            releases.add(new AccountCommandCodec.Release(
                    101L + (i % 12), 68_690_731_000_000L + i, 0, 100L));
        }
        byte[] releaseBatch = AccountCommandBatchCodec.encodeSettleCommands(releases, updateSource);
        assertThat(releaseBatch.length).isEqualTo(33_023);
        assertThat(fragments(releaseBatch.length)).isEqualTo(24);
        // 记录数硬上限由完整批次消息数保证：每轮每流最多 10 条完整消息，每条消息最多
        // AccountCommandBatchCodec.MAX_RECORDS=1000 条命令 → 10 × 1000 = 10,000 条记录，
        // 与水位占位粒度完全一致；fragment 上限只是保护上限，需容纳 10 个最大批次
        // （SETTLE_FILL 1000 条批次 39 fragment × 10 = 390）。
        assertThat(AccountCommandBatchCodec.MAX_RECORDS).isEqualTo(1_000);
        assertThat(WalService.POLL_MAX_BATCHES).isEqualTo(10);
        assertThat(WalService.BATCH_MAX_RECORDS).isEqualTo(1_000);
        assertThat(WalService.POLL_MAX_BATCHES * WalService.BATCH_MAX_RECORDS)
                .isEqualTo(WalService.WATERMARK_RESERVE_RECORDS);
        assertThat(WalService.WATERMARK_RESERVE_RECORDS)
                .isEqualTo(com.exchange.common.rpc.BatchLimits.WATERMARK_RESERVE_RECORDS);
        assertThat(AccountCommandBatchCodec.MAX_RECORDS)
                .isEqualTo(WalService.BATCH_MAX_RECORDS);
        assertThat(fragments(releaseBatch.length)).isEqualTo(24);
        assertThat(WalService.POLL_FRAGMENTS)
                .isEqualTo(10 * fragments(settleBatch.length));
        assertThat(WalService.POLL_FRAGMENTS).isEqualTo(390);

        // account-freeze-wal（3100）只承载 insert 线程的 FREEZE：1000 条 FREEZE 批次
        // 45,010 字节 → 33 fragment/批；10 批次 × 33 = 330。
        byte[] freezeBatch = AccountCommandBatchCodec.encode(
                thousandFreezeCommands(), new AccountCommandBatchCodec.Source(
                        0, OrderSlotBatchCodec.Lane.INSERT, 1L));
        assertThat(freezeBatch.length).isEqualTo(45_023);
        assertThat(fragments(freezeBatch.length)).isEqualTo(33);
        assertThat(WalService.FREEZE_POLL_FRAGMENTS)
                .isEqualTo(10 * fragments(freezeBatch.length));

        // Order 入口为单条记录流（每条消息 1 个 fragment）：10 批次 × 1000 条 = 10,000 fragment。
        assertThat(WalService.ORDER_POLL_FRAGMENTS).isEqualTo(10_000);
    }

    /** 默认 aeron:ipc maxPayload (1376B) 下一条消息需要的 fragment 数。 */
    private static int fragments(int payloadBytes) {
        return (payloadBytes - 1) / MAX_PAYLOAD_BYTES + 1;
    }

    private static List<byte[]> thousandFreezeCommands() {
        List<byte[]> commands = new ArrayList<>();
        for (int i = 0; i < RECORDS_PER_BATCH; i++) {
            commands.add(AccountCommandCodec.encodeFreeze(
                    101L + (i % 12), 68_690_731_000_000L + i, 68_690_731_000_000L + i,
                    1, 0, 100L));
        }
        return commands;
    }

    private static byte[] encodeThousandNewOrders() {
        List<OrderSlotBatchCodec.Record> records = new ArrayList<>();
        for (int i = 0; i < RECORDS_PER_BATCH; i++) {
            long orderId = 68_690_731_000_000L + i;
            OrderRequest request = new OrderRequest(
                    orderId, 100141L + (i % 12), 1, (byte) 1, (byte) 0,
                    100L, 1L, "blt-btc_buy-" + orderId, 1L);
            byte[] payload = OrderIngressCodec.encodeNewOrder(orderId, request);
            records.add(new OrderSlotBatchCodec.Record(payload));
        }
        return OrderSlotBatchCodec.encode(
                1, OrderSlotBatchCodec.Lane.INSERT, 1L, records);
    }

    /**
     * Aeron 分片后的 frame 字节数：按 maxPayloadLength 切 fragment，每片有 32 字节
     * frame header 且整片按 32 字节对齐；调用方需与实测 position 前进量交叉断言。
     */
    private static long aeronWireBytes(int payloadBytes) {
        int fullFrames = (payloadBytes - 1) / MAX_PAYLOAD_BYTES;
        int tailPayload = payloadBytes - fullFrames * MAX_PAYLOAD_BYTES;
        long fullFrameBytes = (long) MAX_PAYLOAD_BYTES + FRAME_HEADER_BYTES;
        long tailFrameBytes = align(FRAME_HEADER_BYTES + tailPayload);
        return fullFrames * fullFrameBytes + tailFrameBytes;
    }

    private static long align(int value) {
        return ((long) value + FRAME_ALIGNMENT - 1L)
                / FRAME_ALIGNMENT * FRAME_ALIGNMENT;
    }
}
