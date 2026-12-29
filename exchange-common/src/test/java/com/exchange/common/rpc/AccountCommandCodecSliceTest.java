package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

/** AccountCommandCodec 切片（offset/length）解码与整数组解码一致。 */
class AccountCommandCodecSliceTest {

    private static byte[] pad(byte[] payload, int prefix, int suffix) {
        byte[] buffer = new byte[prefix + payload.length + suffix];
        java.util.Arrays.fill(buffer, (byte) 0x5A);
        System.arraycopy(payload, 0, buffer, prefix, payload.length);
        return buffer;
    }

    @Test
    void sliceDecodeMatchesFullDecodeForAllCommandTypes() {
        byte[][] commands = {
                AccountCommandCodec.encodeFreeze(101L, 11L, 12L, 3, 2, 1_000L),
                AccountCommandCodec.encodeRelease(101L, 11L, 2, 400L),
                AccountCommandCodec.encodeSettleFill(101L, 7L, 11L, 2, 1_000L, 1, 5L),
                AccountCommandCodec.encodeDeposit(9L, 202L, 1, 5_000L),
        };
        for (byte[] command : commands) {
            byte[] padded = pad(command, 7, 5);
            assertThat(AccountCommandCodec.decode(padded, 7, command.length))
                    .isEqualTo(AccountCommandCodec.decode(command));
            assertThat(AccountCommandCodec.type(padded, 7, command.length))
                    .isEqualTo(AccountCommandCodec.type(command));
            assertThat(AccountCommandCodec.userId(padded, 7, command.length))
                    .isEqualTo(AccountCommandCodec.userId(command));
        }
    }

    @Test
    void decodeSettleFillIntoReusesTargetInstance() {
        AccountCommandCodec.SettleFill target = new AccountCommandCodec.SettleFill();
        byte[] first = AccountCommandCodec.encodeSettleFill(101L, 7L, 11L, 2, 1_000L, 1, 5L);
        AccountCommandCodec.decodeSettleFillInto(first, 0, first.length, target);
        assertThat(target).isEqualTo(new AccountCommandCodec.SettleFill(
                101L, 7L, 11L, 2, 1_000L, 1, 5L));

        AccountCommandCodec.SettleFill firstRef = target;
        byte[] second = AccountCommandCodec.encodeSettleFill(202L, 9L, 12L, 1, 5L, 2, 2_000L);
        byte[] padded = pad(second, 3, 4);
        AccountCommandCodec.decodeSettleFillInto(padded, 3, second.length, target);
        assertThat(target).isSameAs(firstRef);
        assertThat(target).isEqualTo(new AccountCommandCodec.SettleFill(
                202L, 9L, 12L, 1, 5L, 2, 2_000L));
        assertThat(target.copy()).isEqualTo(target).isNotSameAs(target);

        byte[] freeze = AccountCommandCodec.encodeFreeze(1L, 2L, 3L, 4, 5, 6L);
        assertThatThrownBy(() -> AccountCommandCodec.decodeSettleFillInto(
                freeze, 0, freeze.length, target))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not settle fill");
        assertThatThrownBy(() -> AccountCommandCodec.decodeSettleFillInto(
                first, 0, first.length - 1, target))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too short");
        assertThatThrownBy(() -> AccountCommandCodec.decodeSettleFillInto(
                first, 0, first.length, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void freezeIsReusableAndCopyIsIndependent() {
        AccountCommandCodec.Freeze target = new AccountCommandCodec.Freeze();
        target.set(101L, 11L, 12L, 3, 2, 1_000L);
        assertThat(target).isEqualTo(new AccountCommandCodec.Freeze(
                101L, 11L, 12L, 3, 2, 1_000L));
        assertThat(target.symbolId()).isEqualTo(3);
        assertThat(target.accountId()).isEqualTo(2);

        AccountCommandCodec.Freeze copy = target.copy();
        target.set(202L, 21L, 22L, 1, 4, 2_000L);
        assertThat(target.userId()).isEqualTo(202L);
        assertThat(target.orderId()).isEqualTo(21L);
        assertThat(target.freezeId()).isEqualTo(22L);
        assertThat(target.amount()).isEqualTo(2_000L);
        assertThat(copy.userId()).isEqualTo(101L);
        assertThat(copy.amount()).isEqualTo(1_000L);
        assertThat(copy).isNotEqualTo(target);
    }

    @Test
    void sliceDecodeRejectsTruncatedOrInvalidSlices() {
        byte[] settle = AccountCommandCodec.encodeSettleFill(
                101L, 7L, 11L, 2, 1_000L, 1, 5L);
        assertThatThrownBy(() -> AccountCommandCodec.decode(settle, 0, settle.length - 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too short");
        assertThatThrownBy(() -> AccountCommandCodec.decode(settle, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandCodec.decode(settle, 1, settle.length))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandCodec.userId(settle, 0, settle.length - 1))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] badType = settle.clone();
        badType[0] = 99;
        assertThatThrownBy(() -> AccountCommandCodec.decode(badType, 0, badType.length))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unknown account command type");
    }
}
