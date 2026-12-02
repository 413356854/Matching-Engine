package com.me.seq.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class LinkAndControlCodecTest {

    @Test
    void roundTripsLinkMessage() {
        LinkMessage message = new LinkMessage(
                ModuleId.ACCOUNT.id(), LinkType.FREEZE_ACK.id(), 0,
                33, 88, 1, 3, 7,
                "batch".getBytes(StandardCharsets.UTF_8));

        LinkMessage decoded = LinkMessageCodec.decode(LinkMessageCodec.encode(message));
        assertEquals(message, decoded);
    }

    @Test
    void detectsLinkPayloadCorruption() {
        LinkMessage message = new LinkMessage(
                ModuleId.ORDER.id(), LinkType.FREEZE.id(), 0,
                57, 101, 0, 1, 7,
                new byte[]{1, 2, 3, 4});
        byte[] encoded = LinkMessageCodec.encode(message);
        encoded[SeqProtocol.LINK_HEADER_LEN] ^= 0x55;
        assertThrows(IllegalArgumentException.class, () -> LinkMessageCodec.decode(encoded));
    }

    @Test
    void roundTripsControlMessage() {
        ControlMessage message = new ControlMessage(
                MsgType.WAL_APPEND.id(), 0, 7, 42,
                "body".getBytes(StandardCharsets.UTF_8));

        ControlMessage decoded = ControlMessageCodec.decode(ControlMessageCodec.encode(message));
        assertEquals(message, decoded);
    }

    @Test
    void rejectsUnknownMsgType() {
        assertThrows(IllegalArgumentException.class, () -> new ControlMessage(99, 0, 0, 0, new byte[0]));
    }
}
