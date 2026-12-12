package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SnapshotStoreTest {

    @TempDir
    Path tempDir;

    @Test
    void writeAndLoadSnapshot() {
        Path dir = tempDir.resolve("snapshot");
        SnapshotStore store = new SnapshotStore(dir, 9);
        byte[] payload = WalTestSupport.payload("state-at-42");
        SnapshotStore.Snapshot written = store.write(42L, 7L, payload);

        assertThat(written.sequence()).isEqualTo(42L);
        assertThat(written.recordCount()).isEqualTo(7L);
        assertThat(written.stateHash()).hasSize(32);
        assertThat(Files.exists(store.snapshotFile())).isTrue();
        assertThat(Files.exists(store.manifestFile())).isTrue();

        SnapshotStore.Snapshot loaded = store.load();
        assertThat(loaded).isNotNull();
        assertThat(loaded.shardId()).isEqualTo(9);
        assertThat(loaded.sequence()).isEqualTo(42L);
        assertThat(loaded.recordCount()).isEqualTo(7L);
        assertThat(loaded.payload()).isEqualTo(payload);
        assertThat(loaded.stateHash()).isEqualTo(written.stateHash());
    }

    @Test
    void missingSnapshotReturnsNull() {
        SnapshotStore store = new SnapshotStore(tempDir.resolve("empty"), 1);
        assertThat(store.load()).isNull();
    }

    @Test
    void interruptedTempFileDoesNotReplaceOldSnapshot() throws Exception {
        Path dir = tempDir.resolve("snapshot");
        SnapshotStore store = new SnapshotStore(dir, 1);
        store.write(10L, 1L, WalTestSupport.payload("old"));
        Files.write(dir.resolve("snapshot.dat.tmp.fake"), WalTestSupport.payload("garbage"));
        SnapshotStore.Snapshot loaded = store.load();
        assertThat(loaded.sequence()).isEqualTo(10L);
        assertThat(loaded.payload()).isEqualTo(WalTestSupport.payload("old"));
    }

    @Test
    void corruptSnapshotFailsFast() throws Exception {
        Path dir = tempDir.resolve("snapshot");
        SnapshotStore store = new SnapshotStore(dir, 1);
        store.write(5L, 1L, WalTestSupport.payload("payload"));
        Path file = store.snapshotFile();
        WalTestSupport.flipByte(file, 70L); // first payload byte (header is 70 bytes)
        assertThatThrownBy(store::load).isInstanceOf(WalCorruptionException.class);
    }

    @Test
    void overwriteSnapshotKeepsLatest() {
        Path dir = tempDir.resolve("snapshot");
        SnapshotStore store = new SnapshotStore(dir, 1);
        store.write(1L, 1L, WalTestSupport.payload("v1"));
        store.write(2L, 2L, WalTestSupport.payload("v2"));
        assertThat(store.load().sequence()).isEqualTo(2L);
        assertThat(store.load().payload()).isEqualTo(WalTestSupport.payload("v2"));
    }
}