package com.me.seq.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class EpochAndWatermarkTest {

    @Test
    void epochIsMonotonicAndPersistent(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("epochs");
        try (EpochManager epochs = new EpochManager(file)) {
            assertEquals(0, epochs.current(ModuleId.ORDER));
            assertEquals(1, epochs.grant(ModuleId.ORDER));
            assertTrue(epochs.validate(ModuleId.ORDER, 1));
            assertEquals(2, epochs.grant(ModuleId.ORDER));
            assertFalse(epochs.validate(ModuleId.ORDER, 1));
            assertTrue(epochs.validate(ModuleId.ORDER, 2));
        }
        try (EpochManager epochs = new EpochManager(file)) {
            assertEquals(2, epochs.current(ModuleId.ORDER));
            assertTrue(epochs.validate(ModuleId.ORDER, 2));
        }
    }

    @Test
    void floorWaitsForAllExternalWatermarks() {
        WatermarkRegistry registry = new WatermarkRegistry();

        registry.reportSnapshot(ModuleId.ORDER, 100);
        registry.reportPublished(ModuleId.ORDER, 1, 95);
        assertEquals(0, registry.floor(ModuleId.ORDER));

        registry.reportSnapshotRecv(ModuleId.ACCOUNT, LinkType.FREEZE.id(), 90);
        assertEquals(0, registry.floor(ModuleId.ORDER));

        registry.reportSnapshotRecv(ModuleId.ACCOUNT, LinkType.SETTLE.id(), 80);
        assertEquals(80, registry.floor(ModuleId.ORDER));

        registry.reportSnapshotRecv(ModuleId.ACCOUNT, LinkType.SETTLE.id(), 97);
        assertEquals(90, registry.floor(ModuleId.ORDER));

        registry.reportSnapshotRecv(ModuleId.ACCOUNT, LinkType.FREEZE.id(), 120);
        assertEquals(95, registry.floor(ModuleId.ORDER));

        registry.reportSnapshotRecv(ModuleId.ACCOUNT, LinkType.SETTLE.id(), 120);
        registry.reportPublished(ModuleId.ORDER, 1, 120);
        assertEquals(100, registry.floor(ModuleId.ORDER));

        assertThrows(IllegalArgumentException.class,
                () -> registry.reportSnapshotRecv(ModuleId.ORDER, LinkType.FREEZE.id(), 1));
    }

    @Test
    void accountFloorUsesOrderAndAdminSnapshots() {
        WatermarkRegistry registry = new WatermarkRegistry();
        registry.reportSnapshot(ModuleId.ACCOUNT, 50);
        registry.reportPublished(ModuleId.ACCOUNT, 1, 55);
        registry.reportSnapshotRecv(ModuleId.ORDER, LinkType.FREEZE_ACK.id(), 40);
        registry.reportSnapshotRecv(ModuleId.ORDER, LinkType.SETTLE_ACK.id(), 35);
        assertEquals(35, registry.floor(ModuleId.ACCOUNT));

        registry.reportSnapshotRecv(ModuleId.ORDER, LinkType.SETTLE_ACK.id(), 60);
        assertEquals(40, registry.floor(ModuleId.ACCOUNT));
    }
}
