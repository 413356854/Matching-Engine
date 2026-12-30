package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryRequest;
import com.exchange.common.api.WalConsumedQueryResult;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

class WalConsumedQueryCodecTest {

    @Test
    void requestRoundTripForBothModels() {
        for (WalConsumedModel model : WalConsumedModel.values()) {
            byte[] encoded = WalConsumedQueryCodec.encodeRequest(
                    77L, model, 3);

            WalConsumedQueryCodec.Request decoded =
                    WalConsumedQueryCodec.decodeRequest(encoded);

            assertThat(decoded.correlationId()).isEqualTo(77L);
            assertThat(decoded.query())
                    .isEqualTo(new WalConsumedQueryRequest(model, 3));
        }
    }

    @Test
    void responseRoundTripKeepsNamedOrderChannelsAndJsonShape() {
        WalConsumedQueryResult result =
                WalConsumedQueryResult.orderSlot(0, 11L, 12L, 13L, 14L, 15L);

        byte[] encoded = WalConsumedQueryCodec.encodeResponse(88L, result);
        WalConsumedQueryCodec.Response decoded =
                WalConsumedQueryCodec.decodeResponse(encoded);

        assertThat(decoded.correlationId()).isEqualTo(88L);
        assertThat(decoded.result()).isEqualTo(result);
        assertThat(result.sequences()).containsOnlyKeys(
                WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ,
                WalConsumedQueryResult.ORDER_UPDATE_CONSUMED_SEQ,
                WalConsumedQueryResult.ORDER_CANCEL_CONSUMED_SEQ,
                WalConsumedQueryResult.ORDER_FREEZE_ACK_CONSUMED_SEQ,
                WalConsumedQueryResult.ORDER_DISTRIBUTED_SEQ);
        assertThat(result.sequence(WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ))
                .isEqualTo(11L);
        assertThat(result.sequence(WalConsumedQueryResult.ORDER_CANCEL_CONSUMED_SEQ))
                .isEqualTo(13L);
        assertThat(result.distributedSequence()).isEqualTo(15L);
        assertThat(result.replayConsumedSequence()).isEqualTo(11L);
        assertThat(result.safeReplaySequence()).isEqualTo(11L);
        assertThat(result.toJson()).isEqualTo(
                "{\"model\":\"orderSlot\",\"slot\":0,"
                        + "\"orderInsertConsumedSeq\":11,"
                        + "\"orderUpdateConsumedSeq\":12,"
                        + "\"orderCancelConsumedSeq\":13,"
                        + "\"orderFreezeAckConsumedSeq\":14,"
                        + "\"orderDistributedSeq\":15}");
    }

    @Test
    void accountResponseRoundTripUsesSharedAccountChannel() {
        WalConsumedQueryResult result = WalConsumedQueryResult.accountSlot(1, 21L, 23L);

        WalConsumedQueryResult decoded =
                WalConsumedQueryCodec.decodeResponse(
                        WalConsumedQueryCodec.encodeResponse(99L, result)).result();

        assertThat(decoded).isEqualTo(result);
        assertThat(decoded.sequences()).containsOnlyKeys(
                WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ,
                WalConsumedQueryResult.ACCOUNT_DISTRIBUTED_SEQ);
        assertThat(decoded.sequence(WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ))
                .isEqualTo(21L);
        assertThat(result.distributedSequence()).isEqualTo(23L);
        assertThat(result.replayConsumedSequence()).isEqualTo(21L);
        assertThat(result.safeReplaySequence()).isEqualTo(21L);
        assertThat(result.toJson()).isEqualTo(
                "{\"model\":\"accountSlot\",\"slot\":1,\"accountConsumedSeq\":21,"
                        + "\"accountDistributedSeq\":23}");
        assertThatThrownBy(() -> decoded.sequence("missing"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void responseRoundTripKeepsWalCommittedProgressChannel() {
        WalConsumedQueryResult order = WalConsumedQueryResult.orderSlot(
                0, 11L, 12L, 13L, 14L, 15L, 16L);
        WalConsumedQueryResult orderDecoded = WalConsumedQueryCodec.decodeResponse(
                WalConsumedQueryCodec.encodeResponse(7L, order)).result();
        assertThat(orderDecoded).isEqualTo(order);
        assertThat(orderDecoded.walCommittedSequence()).isEqualTo(16L);
        assertThat(orderDecoded.safeReplaySequence()).isEqualTo(11L);
        assertThat(orderDecoded.toJson()).contains(
                "\"walCommittedSeq\":16");

        WalConsumedQueryResult account = WalConsumedQueryResult.accountSlot(
                1, 21L, 23L, 24L);
        WalConsumedQueryResult accountDecoded = WalConsumedQueryCodec.decodeResponse(
                WalConsumedQueryCodec.encodeResponse(8L, account)).result();
        assertThat(accountDecoded).isEqualTo(account);
        assertThat(accountDecoded.walCommittedSequence()).isEqualTo(24L);
        assertThat(accountDecoded.toJson()).contains("\"walCommittedSeq\":24");
    }

    @Test
    void parsesModelAliasesCaseInsensitively() {
        assertThat(WalConsumedModel.parse("orderSlot"))
                .isEqualTo(WalConsumedModel.ORDER_SLOT);
        assertThat(WalConsumedModel.parse("ORDER"))
                .isEqualTo(WalConsumedModel.ORDER_SLOT);
        assertThat(WalConsumedModel.parse("account_slot"))
                .isEqualTo(WalConsumedModel.ACCOUNT_SLOT);
        assertThat(WalConsumedModel.parse("Account"))
                .isEqualTo(WalConsumedModel.ACCOUNT_SLOT);
        assertThatThrownBy(() -> WalConsumedModel.parse("unknown"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsBadMagicVersionLengthAndValues() {
        byte[] request = WalConsumedQueryCodec.encodeRequest(
                1L, WalConsumedModel.ORDER_SLOT, 0);
        assertThatThrownBy(() -> WalConsumedQueryCodec.decodeRequest(new byte[4]))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] badRequestMagic = request.clone();
        badRequestMagic[0] ^= 1;
        assertThatThrownBy(() -> WalConsumedQueryCodec.decodeRequest(badRequestMagic))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] badRequestVersion = request.clone();
        badRequestVersion[5] ^= 1;
        assertThatThrownBy(() -> WalConsumedQueryCodec.decodeRequest(badRequestVersion))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] response = WalConsumedQueryCodec.encodeResponse(
                2L, WalConsumedQueryResult.orderSlot(0, 1L, 2L, 3L, 4L));
        assertThatThrownBy(() -> WalConsumedQueryCodec.decodeResponse(
                Arrays.copyOf(response, response.length - 1)))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] badResponseVersion = response.clone();
        badResponseVersion[5] ^= 1;
        assertThatThrownBy(() -> WalConsumedQueryCodec.decodeResponse(badResponseVersion))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WalConsumedQueryCodec.decodeResponse(request))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void requestAndResultRejectInvalidModelSlotOrSequence() {
        assertThatThrownBy(() -> new WalConsumedQueryRequest(null, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new WalConsumedQueryRequest(
                WalConsumedModel.ORDER_SLOT, -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WalConsumedQueryResult.accountSlot(0, -1L))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
