package com.me.seq.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.KafkaWalOutput;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.Status;
import com.me.seq.protocol.WalRecord;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SeqServerTest {

    @Test
    void appendsOverAeronAndRecoversOnServerRestart(@TempDir Path dir) throws Exception {
        SeqServerConfig config = new SeqServerConfig(
                dir, "aeron:ipc", 2001, 2002, 2003,
                true, true, 16 * 1024 * 1024, 2 * 1024 * 1024,
                Set.of(ModuleId.ORDER), WalConfig.defaults());

        try (SeqServer server = new SeqServer(config);
             SeqClient client = new SeqClient(config, 5000)) {
            long epoch = client.grantEpoch(ModuleId.ORDER, 5000);
            AppendResult result = client.append(record(1, 11, epoch), epoch, 5000);
            assertEquals(Status.OK, result.status());
            assertEquals(1, result.durableOpSeq());

            SeqClient.BarrierResult barrier = client.barrier(ModuleId.ORDER, 1, 5000);
            assertEquals(Status.OK, barrier.status());
            assertEquals(1, barrier.durableOpSeq());

            WalRecord found = client.lookup(ModuleId.ORDER, LinkType.FREEZE, 11, 5000);
            assertNotNull(found);
            assertEquals(1, found.opSeq());

            SeqClient.WatermarkResult watermark =
                    client.watermark(ModuleId.ORDER, LinkType.FREEZE, 5000);
            assertEquals(11, watermark.durableLinkSeq());
            assertEquals(1, watermark.durableOpSeq());

            List<byte[]> read = client.readRaw(ModuleId.ORDER, 1, 1 << 20, 10, 5000);
            assertEquals(1, read.size());
        }

        try (SeqServer server = new SeqServer(config);
             SeqClient client = new SeqClient(config, 5000)) {
            long epoch = client.grantEpoch(ModuleId.ORDER, 5000);
            assertEquals(1, server.store().durableOpSeq(ModuleId.ORDER));

            AppendResult second = client.append(record(2, 12, epoch), epoch, 5000);
            assertEquals(Status.OK, second.status());
            assertEquals(2, second.durableOpSeq());

            AppendResult duplicate = client.append(record(2, 12, epoch), epoch, 5000);
            assertEquals(Status.DUPLICATE, duplicate.status());
        }
    }

    private static WalRecord record(long opSeq, long linkSeq, long epoch) {
        return new WalRecord(
                ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.FREEZE.id(), 0,
                opSeq, linkSeq, epoch,
                new KafkaInputRef(1, 0, opSeq),
                0,
                List.of(
                        new KafkaWalOutput(2, 0, 0, List.of(), new byte[]{1},
                                "value".getBytes(StandardCharsets.UTF_8)),
                        new AeronWalOutput(1001, linkSeq, 0, 1, new byte[]{9})));
    }
}
