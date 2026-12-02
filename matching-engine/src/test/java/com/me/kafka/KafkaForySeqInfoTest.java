package com.me.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.me.shared.event.SeqInfoManifest;
import java.util.Map;
import org.apache.fory.Fory;
import org.junit.jupiter.api.Test;

/** seq-info manifest 的 Kafka Fory 往返。 */
class KafkaForySeqInfoTest {

    @Test
    void seqInfoManifestRoundTrips() {
        Fory fory = KafkaFory.newFory();
        SeqInfoManifest manifest = new SeqInfoManifest(
                1, 2, 3, 0,
                Map.of("me.funds-batch", 5),
                Map.of("me.funds-batch", 4L),
                0L, 123L);

        byte[] bytes = fory.serialize(manifest);
        assertEquals(manifest, fory.deserialize(bytes, SeqInfoManifest.class));
    }
}
