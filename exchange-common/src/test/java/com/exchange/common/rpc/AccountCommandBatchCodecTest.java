package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class AccountCommandBatchCodecTest {

    private static final byte[] FREEZE = AccountCommandCodec.encodeFreeze(
            101L, 1L, 11L, 1, 2, 1_000L);
    private static final byte[] RELEASE = AccountCommandCodec.encodeRelease(
            101L, 1L, 2, 400L);
    private static final byte[] SETTLE = AccountCommandCodec.encodeSettleFill(
            101L, 7L, 1L, 2, 1_000L, 1, 5L);

    @Test
    void roundTripsCommandsInTheirOriginalOrderAndEncoding() {
        byte[] encoded = AccountCommandBatchCodec.encode(List.of(FREEZE, RELEASE, SETTLE));

        assertThat(AccountCommandBatchCodec.isBatch(encoded)).isTrue();
        assertThat(AccountCommandBatchCodec.decode(encoded))
                .usingElementComparator(AccountCommandBatchCodecTest::compareBytes)
                .containsExactly(FREEZE, RELEASE, SETTLE);
        assertThat(AccountCommandCodec.decode(AccountCommandBatchCodec.decode(encoded).get(0)))
                .isInstanceOf(AccountCommandCodec.Freeze.class);
        assertThat(AccountCommandCodec.decode(AccountCommandBatchCodec.decode(encoded).get(2)))
                .isInstanceOf(AccountCommandCodec.SettleFill.class);
    }

    @Test
    void versionTwoRoundTripsOrderSourceMetadata() {
        AccountCommandBatchCodec.Source source = new AccountCommandBatchCodec.Source(
                1, OrderSlotBatchCodec.Lane.INSERT, 120L);
        byte[] encoded = AccountCommandBatchCodec.encodeFreezeCommands(
                List.of(new AccountCommandCodec.Freeze(
                        101L, 1L, 11L, 1, 2, 1_000L)), source);
        AccountCommandBatchCodec.DecodedBatch decoded =
                AccountCommandBatchCodec.decodeBatch(encoded);
        assertThat(decoded.source()).isEqualTo(source);
        assertThat(decoded.commands()).hasSize(1);
        assertThat(AccountCommandBatchCodec.decode(encoded)).hasSize(1);
        assertThat(AccountCommandBatchCodec.decodeBatch(
                AccountCommandBatchCodec.encode(List.of(FREEZE))).source()).isNull();
    }

    @Test
    void encodeSettleFillsMatchesPerCommandEncodingAndRoundTrips() {
        AccountCommandCodec.SettleFill buyer = new AccountCommandCodec.SettleFill(
                101L, 7L, 1L, 2, 1_000L, 1, 5L);
        AccountCommandCodec.SettleFill seller = new AccountCommandCodec.SettleFill(
                202L, 7L, 2L, 1, 5L, 2, 1_000L);
        byte[] expected = AccountCommandBatchCodec.encode(List.of(
                AccountCommandCodec.encodeSettleFill(
                        buyer.userId(), buyer.tradeId(), buyer.orderId(),
                        buyer.debitAccountId(), buyer.debitAmount(),
                        buyer.creditAccountId(), buyer.creditAmount()),
                AccountCommandCodec.encodeSettleFill(
                        seller.userId(), seller.tradeId(), seller.orderId(),
                        seller.debitAccountId(), seller.debitAmount(),
                        seller.creditAccountId(), seller.creditAmount())));

        byte[] encoded = AccountCommandBatchCodec.encodeSettleFills(List.of(buyer, seller));

        assertThat(encoded).isEqualTo(expected);
        assertThat(AccountCommandBatchCodec.isBatch(encoded)).isTrue();
        List<byte[]> payloads = AccountCommandBatchCodec.decode(encoded);
        assertThat(payloads).hasSize(2);
        assertThat(AccountCommandCodec.decode(payloads.get(0))).isEqualTo(buyer);
        assertThat(AccountCommandCodec.decode(payloads.get(1))).isEqualTo(seller);
        assertThat(payloads.get(0)).hasSize(AccountCommandCodec.SETTLE_FILL_LENGTH);
    }

    @Test
    void encodeSettleCommandsKeepsMixedReleaseAndSettleFillOrder() {
        AccountCommandCodec.Release firstRelease = new AccountCommandCodec.Release(
                101L, 1L, 2, 400L);
        AccountCommandCodec.SettleFill fill = new AccountCommandCodec.SettleFill(
                101L, 7L, 1L, 2, 1_000L, 1, 5L);
        AccountCommandCodec.Release lastRelease = new AccountCommandCodec.Release(
                202L, 2L, 1, 5L);
        byte[] expected = AccountCommandBatchCodec.encode(List.of(
                AccountCommandCodec.encodeRelease(
                        firstRelease.userId(), firstRelease.orderId(),
                        firstRelease.accountId(), firstRelease.amount()),
                AccountCommandCodec.encodeSettleFill(
                        fill.userId(), fill.tradeId(), fill.orderId(),
                        fill.debitAccountId(), fill.debitAmount(),
                        fill.creditAccountId(), fill.creditAmount()),
                AccountCommandCodec.encodeRelease(
                        lastRelease.userId(), lastRelease.orderId(),
                        lastRelease.accountId(), lastRelease.amount())));

        byte[] encoded = AccountCommandBatchCodec.encodeSettleCommands(
                List.of(firstRelease, fill, lastRelease));

        assertThat(encoded).isEqualTo(expected);
        assertThat(AccountCommandBatchCodec.isBatch(encoded)).isTrue();
        List<byte[]> payloads = AccountCommandBatchCodec.decode(encoded);
        assertThat(payloads).hasSize(3);
        assertThat(AccountCommandCodec.decode(payloads.get(0))).isEqualTo(firstRelease);
        assertThat(AccountCommandCodec.decode(payloads.get(1))).isEqualTo(fill);
        assertThat(AccountCommandCodec.decode(payloads.get(2))).isEqualTo(lastRelease);
        assertThat(payloads.get(0)).hasSize(AccountCommandCodec.RELEASE_LENGTH);
        assertThat(payloads.get(1)).hasSize(AccountCommandCodec.SETTLE_FILL_LENGTH);
        assertThat(payloads.get(2)).hasSize(AccountCommandCodec.RELEASE_LENGTH);
    }

    @Test
    void encodeSettleCommandsRejectsEmptyOrNonSettleCommands() {
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleCommands(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleCommands(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleCommands(
                Arrays.asList(new AccountCommandCodec.Release(101L, 1L, 2, 400L), null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleCommands(
                List.of(new AccountCommandCodec.Freeze(
                        101L, 1L, 11L, 1, 2, 1_000L))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleCommands(
                List.of(new AccountCommandCodec.Deposit(9L, 101L, 2, 500L))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void encodeFreezeCommandsMatchesPerCommandEncodingAndRoundTrips() {
        AccountCommandCodec.Freeze freeze = new AccountCommandCodec.Freeze(
                101L, 1L, 11L, 1, 2, 1_000L);
        AccountCommandCodec.Release release = new AccountCommandCodec.Release(
                101L, 1L, 2, 400L);
        byte[] expected = AccountCommandBatchCodec.encode(List.of(
                AccountCommandCodec.encodeFreeze(
                        freeze.userId(), freeze.orderId(), freeze.freezeId(),
                        freeze.symbolId(), freeze.accountId(), freeze.amount()),
                AccountCommandCodec.encodeRelease(
                        release.userId(), release.orderId(),
                        release.accountId(), release.amount())));

        byte[] encoded = AccountCommandBatchCodec.encodeFreezeCommands(
                List.of(freeze, release));

        assertThat(encoded).isEqualTo(expected);
        assertThat(AccountCommandBatchCodec.isBatch(encoded)).isTrue();
        List<byte[]> payloads = AccountCommandBatchCodec.decode(encoded);
        assertThat(payloads).hasSize(2);
        assertThat(AccountCommandCodec.decode(payloads.get(0))).isEqualTo(freeze);
        assertThat(AccountCommandCodec.decode(payloads.get(1))).isEqualTo(release);
        assertThat(payloads.get(0)).hasSize(AccountCommandCodec.FREEZE_LENGTH);
        assertThat(payloads.get(1)).hasSize(AccountCommandCodec.RELEASE_LENGTH);
    }

    @Test
    void encodeFreezeCommandsRejectsEmptyOrNonFreezeCommands() {
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeFreezeCommands(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeFreezeCommands(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeFreezeCommands(
                Arrays.asList(new AccountCommandCodec.Release(101L, 1L, 2, 400L), null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeFreezeCommands(
                List.of(new AccountCommandCodec.SettleFill(
                        101L, 7L, 1L, 2, 1_000L, 1, 5L))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeFreezeCommands(
                List.of(new AccountCommandCodec.Deposit(9L, 101L, 2, 500L))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void encodeSettleCommandsIntoReusesTargetBufferAndSupportsSubrange() {
        AccountCommandCodec.Release firstRelease = new AccountCommandCodec.Release(
                101L, 1L, 2, 400L);
        AccountCommandCodec.SettleFill fill = new AccountCommandCodec.SettleFill(
                101L, 7L, 1L, 2, 1_000L, 1, 5L);
        AccountCommandCodec.Release lastRelease = new AccountCommandCodec.Release(
                202L, 2L, 1, 5L);
        List<AccountCommandCodec.Command> commands =
                List.of(firstRelease, fill, lastRelease);
        AccountCommandBatchCodec.Source source = new AccountCommandBatchCodec.Source(
                1, OrderSlotBatchCodec.Lane.UPDATE, 77L);
        byte[] expected = AccountCommandBatchCodec.encodeSettleCommands(
                commands.subList(1, 3), source);
        int needed = AccountCommandBatchCodec.settleCommandsLength(commands, 1, 3, source);
        assertThat(needed).isEqualTo(expected.length);
        assertThat(AccountCommandBatchCodec.MAX_ENVELOPE_LENGTH)
                .isEqualTo(AccountCommandBatchCodec.SOURCE_HEADER_LENGTH
                        + AccountCommandBatchCodec.MAX_RECORDS
                                * (AccountCommandBatchCodec.RECORD_HEADER_LENGTH
                                        + AccountCommandCodec.SETTLE_FILL_LENGTH));
        byte[] buffer = new byte[needed + 4];
        Arrays.fill(buffer, (byte) 0x5A);

        int length = AccountCommandBatchCodec.encodeSettleCommandsInto(
                commands, 1, 3, source, buffer);

        assertThat(length).isEqualTo(expected.length);
        assertThat(Arrays.copyOf(buffer, length)).isEqualTo(expected);
        assertThat(buffer[length]).isEqualTo((byte) 0x5A);
        AccountCommandBatchCodec.DecodedBatch decoded = AccountCommandBatchCodec.decodeBatch(
                Arrays.copyOf(buffer, length));
        assertThat(decoded.source()).isEqualTo(source);
        assertThat(decoded.commands()).hasSize(2);
        assertThat(AccountCommandCodec.decode(decoded.commands().get(0))).isEqualTo(fill);
        assertThat(AccountCommandCodec.decode(decoded.commands().get(1)))
                .isEqualTo(lastRelease);

        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleCommandsInto(
                commands, 1, 3, source, new byte[length - 1]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleCommandsInto(
                commands, 1, 3, source, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleCommandsInto(
                commands, -1, 2, source, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleCommandsInto(
                commands, 2, 1, source, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleCommandsInto(
                commands, 0, 4, source, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleCommandsInto(
                Arrays.asList(fill, null), 0, 2, source, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.settleCommandsLength(
                List.of(new AccountCommandCodec.Freeze(
                        101L, 1L, 11L, 1, 2, 1_000L)), 0, 1, source))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("release/settle-fill");
    }

    @Test
    void encodeFreezeCommandsIntoReusesTargetBufferAndSupportsSubrange() {
        AccountCommandCodec.Freeze freeze = new AccountCommandCodec.Freeze(
                101L, 1L, 11L, 1, 2, 1_000L);
        AccountCommandCodec.Release release = new AccountCommandCodec.Release(
                101L, 1L, 2, 400L);
        AccountCommandCodec.Freeze secondFreeze = new AccountCommandCodec.Freeze(
                202L, 2L, 12L, 1, 2, 2_000L);
        List<AccountCommandCodec.Command> commands = List.of(freeze, release, secondFreeze);
        byte[] expected = AccountCommandBatchCodec.encodeFreezeCommands(
                List.of(release, secondFreeze));
        int needed = AccountCommandBatchCodec.freezeCommandsLength(commands, 1, 3, null);
        assertThat(needed).isEqualTo(expected.length);
        byte[] buffer = new byte[needed + 4];
        Arrays.fill(buffer, (byte) 0x5A);

        int length = AccountCommandBatchCodec.encodeFreezeCommandsInto(
                commands, 1, 3, null, buffer);

        assertThat(length).isEqualTo(expected.length);
        assertThat(Arrays.copyOf(buffer, length)).isEqualTo(expected);
        assertThat(buffer[length]).isEqualTo((byte) 0x5A);
        AccountCommandBatchCodec.DecodedBatch decoded = AccountCommandBatchCodec.decodeBatch(
                Arrays.copyOf(buffer, length));
        assertThat(decoded.source()).isNull();
        assertThat(AccountCommandCodec.decode(decoded.commands().get(0))).isEqualTo(release);
        assertThat(AccountCommandCodec.decode(decoded.commands().get(1)))
                .isEqualTo(secondFreeze);

        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeFreezeCommandsInto(
                commands, 1, 3, null, new byte[length - 1]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeFreezeCommandsInto(
                commands, 0, 0, null, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.freezeCommandsLength(
                List.of(new AccountCommandCodec.SettleFill(
                        101L, 7L, 1L, 2, 1_000L, 1, 5L)), 0, 1, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("freeze/release");
    }

    @Test
    void encodeSettleFillsRejectsEmptyOrNullInput() {
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleFills(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleFills(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encodeSettleFills(
                Arrays.asList(new AccountCommandCodec.SettleFill(
                        101L, 7L, 1L, 2, 1_000L, 1, 5L), null)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void enforcesMaxRecordsPerBatchMessage() {
        assertThat(AccountCommandBatchCodec.MAX_RECORDS).isEqualTo(1_000);
        java.util.List<byte[]> thousand = java.util.Collections.nCopies(
                AccountCommandBatchCodec.MAX_RECORDS, RELEASE);
        byte[] encoded = AccountCommandBatchCodec.encode(thousand);
        assertThat(AccountCommandBatchCodec.decode(encoded)).hasSize(1_000);
        java.util.List<byte[]> tooMany = java.util.Collections.nCopies(
                AccountCommandBatchCodec.MAX_RECORDS + 1, RELEASE);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encode(tooMany))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exceeds");

        byte[] oversizedHeader = encoded.clone();
        ByteBuffer.wrap(oversizedHeader).order(java.nio.ByteOrder.BIG_ENDIAN)
                .putInt(6, AccountCommandBatchCodec.MAX_RECORDS + 1);
        assertThatThrownBy(() -> AccountCommandBatchCodec.decode(oversizedHeader))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("count");
    }

    @Test
    void rawSingleCommandIsNotMisclassifiedAsBatch() {
        assertThat(AccountCommandBatchCodec.isBatch(FREEZE)).isFalse();
        assertThat(AccountCommandBatchCodec.isBatch(null)).isFalse();
        assertThat(AccountCommandBatchCodec.isBatch(new byte[0])).isFalse();
    }

    @Test
    void rejectsEmptyAndInvalidBatches() {
        assertThatThrownBy(() -> AccountCommandBatchCodec.encode(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encode(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.encode(Arrays.asList(FREEZE, null)))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] encoded = AccountCommandBatchCodec.encode(List.of(FREEZE, SETTLE));
        assertThatThrownBy(() -> AccountCommandBatchCodec.decode(
                Arrays.copyOf(encoded, encoded.length - 1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.decode(Arrays.copyOf(encoded, 5)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandBatchCodec.decode(
                Arrays.copyOf(encoded, encoded.length + 1)))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] wrongVersion = Arrays.copyOf(encoded, encoded.length);
        ByteBuffer.wrap(wrongVersion).position(4).putShort((short) 2);
        assertThat(AccountCommandBatchCodec.isBatch(wrongVersion)).isTrue();
        assertThatThrownBy(() -> AccountCommandBatchCodec.decode(wrongVersion))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] zeroCount = Arrays.copyOf(encoded, AccountCommandBatchCodec.HEADER_LENGTH);
        ByteBuffer.wrap(zeroCount).position(6).putInt(0);
        assertThatThrownBy(() -> AccountCommandBatchCodec.decode(zeroCount))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static int compareBytes(byte[] left, byte[] right) {
        return Arrays.compareUnsigned(left, right);
    }

    @Test
    void decodedViewMatchesDecodeBatchAndIgnoresReusedBufferTail() {
        AccountCommandBatchCodec.Source source = new AccountCommandBatchCodec.Source(
                1, OrderSlotBatchCodec.Lane.UPDATE, 120L);
        byte[] encoded = AccountCommandBatchCodec.encodeFreezeCommands(
                List.of(
                        new AccountCommandCodec.Freeze(101L, 1L, 11L, 1, 2, 1_000L),
                        new AccountCommandCodec.Release(101L, 1L, 2, 400L)),
                source);
        byte[] buffer = new byte[AccountCommandBatchCodec.MAX_ENVELOPE_LENGTH];
        System.arraycopy(encoded, 0, buffer, 0, encoded.length);
        Arrays.fill(buffer, encoded.length, encoded.length + 16, (byte) 0x5A);
        AccountCommandBatchCodec.DecodedView view = new AccountCommandBatchCodec.DecodedView();

        assertThat(view.decode(buffer, encoded.length)).isSameAs(view);
        assertThat(view.count()).isEqualTo(2);
        assertThat(view.hasSource()).isTrue();
        assertThat(view.sourceOrderSlot()).isEqualTo(1);
        assertThat(view.sourceLane()).isEqualTo(OrderSlotBatchCodec.Lane.UPDATE);
        assertThat(view.sourceSequence()).isEqualTo(120L);
        assertThat(AccountCommandCodec.decode(buffer, view.offset(0), view.length(0)))
                .isEqualTo(AccountCommandCodec.decode(AccountCommandBatchCodec.decode(encoded).get(0)));
        assertThat(AccountCommandCodec.decode(buffer, view.offset(1), view.length(1)))
                .isEqualTo(AccountCommandCodec.decode(AccountCommandBatchCodec.decode(encoded).get(1)));

        // v1 批次无来源；isBatch 按实际长度判断，忽略复用缓冲尾部残留。
        byte[] v1 = AccountCommandBatchCodec.encode(List.of(FREEZE));
        System.arraycopy(v1, 0, buffer, 0, v1.length);
        assertThat(AccountCommandBatchCodec.isBatch(buffer, v1.length)).isTrue();
        assertThat(AccountCommandBatchCodec.isBatch(buffer, 3)).isFalse();
        assertThat(view.decode(buffer, v1.length).hasSource()).isFalse();
        assertThat(view.count()).isEqualTo(1);

        // 与 decodeBatch 一致：截断/尾部多余/非法来源均拒绝。
        assertThatThrownBy(() -> view.decode(encoded, encoded.length - 1))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] trailing = Arrays.copyOf(encoded, encoded.length + 1);
        assertThatThrownBy(() -> view.decode(trailing, trailing.length))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trailing");
        byte[] badLane = encoded.clone();
        badLane[10] = 9;
        assertThatThrownBy(() -> view.decode(badLane, badLane.length))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] sourceOnly = Arrays.copyOf(encoded, 6 + Integer.BYTES + 1 + Long.BYTES);
        assertThatThrownBy(() -> view.decode(sourceOnly, sourceOnly.length))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
