package com.me.aeron;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.me.account.dto.AeronDepositCommandsBatch;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettlementCommand;
import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalRecord;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.shared.event.FundsLogType;
import com.me.shared.event.OrderFreezeResultEvent;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.List;
import org.agrona.ExpandableArrayBuffer;
import org.junit.jupiter.api.Test;

/** 冻结账单与 WAL 记录的 Aeron 编解码往返。 */
class AeronCodecTest {

    private final AeronCodec codec = new AeronCodec(new AeronProperties(
            "./target/aeron", "aeron:ipc", 1001, 1101, 2001, 2007, 2009, 2008,
            2002, 2003, 2004, 2005, 2006, true, true, 16 * 1024 * 1024,
            32 * 1024 * 1024, 16384, "sleeping", 50_000));

    @Test
    void freezeBatchRoundTrips() {
        AeronFreezeCommandsBatch batch = new AeronFreezeCommandsBatch(7, "BTC-USDT",
                123, 3, 456L,
                List.of(new FundsCommand("freeze:1", 42L, "USDT", FundsLogType.ORDER_FREEZE, 100_000L, 99L)));

        byte[] payload = codec.encodeFreezeBatch(batch);
        assertEquals(batch, codec.decodeFreezeBatch(payload));

        ExpandableArrayBuffer buffer = new ExpandableArrayBuffer(1024);
        buffer.putInt(0, payload.length, ByteOrder.BIG_ENDIAN);
        buffer.putBytes(Integer.BYTES, payload);
        assertEquals(batch, codec.decodeFreezeBatch(buffer, 0, Integer.BYTES + payload.length));
    }

    @Test
    void walRecordRoundTrips() {
        byte[] freezePayload = codec.encodeFreezeBatch(new AeronFreezeCommandsBatch(7,
                "BTC-USDT", 123, 3, 456L, List.of(new FundsCommand("freeze:1", 42L, "USDT", FundsLogType.ORDER_FREEZE, 100_000L, 99L))));
        WalRecord record = new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.FREEZE.id(), 11L, 7L, 0, new KafkaInputRef(123, 3, 456L), List.of(new AeronWalOutput(2002, 7L, 0, 1, freezePayload)));

        ExpandableArrayBuffer buffer = new ExpandableArrayBuffer(1024);
        int length = codec.encodeWalRecord(record, buffer, 0);

        assertEquals(record, codec.decodeWalRecord(buffer, 0, length));
    }

    @Test
    void depositBatchRoundTrips() {
        AeronDepositCommandsBatch batch = new AeronDepositCommandsBatch(3,
                List.of(new FundsCommand("admin-deposit:1", 42L, "USDT", FundsLogType.DEPOSIT, 100_000L, 0L)));

        byte[] payload = codec.encodeDepositBatch(batch);
        assertEquals(batch, codec.decodeDepositBatch(payload));

        ExpandableArrayBuffer buffer = new ExpandableArrayBuffer(1024);
        buffer.putInt(0, payload.length, ByteOrder.BIG_ENDIAN);
        buffer.putBytes(Integer.BYTES, payload);
        assertEquals(batch, codec.decodeDepositBatch(
                buffer, 0, Integer.BYTES + payload.length));
    }

    @Test
    void freezeResultBatchRoundTrips() {
        AeronFreezeResultBatch batch = new AeronFreezeResultBatch(9, "BTC-USDT", 123, 3, 456L,
                List.of(new OrderFreezeResultEvent("freeze:1", 99L, true, null)));

        byte[] payload = codec.encodeFreezeResultBatch(batch);
        assertEquals(batch, codec.decodeFreezeResultBatch(payload));

        ExpandableArrayBuffer buffer = new ExpandableArrayBuffer(1024);
        buffer.putInt(0, payload.length, ByteOrder.BIG_ENDIAN);
        buffer.putBytes(Integer.BYTES, payload);
        assertEquals(batch, codec.decodeFreezeResultBatch(
                buffer, 0, Integer.BYTES + payload.length));
    }

    @Test
    void settlementBatchRoundTrips() {
        AeronSettlementBatch batch = new AeronSettlementBatch(11, "BTC-USDT", 123, 3, 456L,
                List.of(new TradeSettlementCommand("settle:1", List.of(new TradeSettlementCommand.SettlementLeg(
                                42L, "USDT", FundsLogType.TRADE_SETTLE_OUT, 1_000L)))));

        byte[] payload = codec.encodeSettlementBatch(batch);
        assertEquals(batch, codec.decodeSettlementBatch(payload));
    }

    @Test
    void duplicateStreamIdsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> new AeronProperties(
                "./target/aeron", "aeron:ipc", 1001, 1101, 2001, 2007, 2009, 2008,
                2001, 2003, 2004, 2005, 2006, true, true, 16 * 1024 * 1024,
                32 * 1024 * 1024, 16384, "sleeping", 50_000));
    }
}
