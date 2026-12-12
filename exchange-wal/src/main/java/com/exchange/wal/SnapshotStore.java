package com.exchange.wal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.zip.CRC32C;

/**
 * Atomic snapshot file with CRC32C and SHA-256 checksums.
 *
 * <pre>
 * header(70) := magic:int | version:short | shardId:int | sequence:long | recordCount:long
 *              | createdAtMillis:long | payloadLength:int | stateHash:byte[32]
 * payload     := payloadLength bytes
 * checksum    := crc32c(header + payload):int
 * </pre>
 */
public final class SnapshotStore {

    private static final int MAGIC = 0x534E4150; // "SNAP"
    private static final short FORMAT_VERSION = 1;
    private static final int STATE_HASH_LENGTH = 32;
    private static final int HEADER_LENGTH =
            4 + 2 + 4 + 8 + 8 + 8 + 4 + STATE_HASH_LENGTH;
    private static final int CHECKSUM_LENGTH = 4;

    public record Snapshot(
            int shardId,
            long sequence,
            long recordCount,
            long createdAtMillis,
            byte[] stateHash,
            byte[] payload) {

        public Snapshot {
            stateHash = stateHash.clone();
            payload = payload.clone();
        }

        @Override
        public byte[] stateHash() {
            return stateHash.clone();
        }

        @Override
        public byte[] payload() {
            return payload.clone();
        }
    }

    private final Path dir;
    private final int shardId;
    private final Path snapshotFile;
    private final Path manifestFile;

    public SnapshotStore(Path dir, int shardId) {
        this.dir = dir;
        this.shardId = shardId;
        this.snapshotFile = dir.resolve("snapshot.dat");
        this.manifestFile = dir.resolve("snapshot.manifest");
    }

    public Snapshot write(long sequence, long recordCount, byte[] payload) {
        if (sequence < 0L || recordCount < 0L || payload == null) {
            throw new IllegalArgumentException("invalid snapshot arguments");
        }
        WalFiles.ensureDirectory(dir);
        byte[] stateHash = sha256(payload);
        long createdAtMillis = System.currentTimeMillis();
        byte[] headerBytes = new byte[HEADER_LENGTH];
        ByteBuffer header = ByteBuffer.wrap(headerBytes).order(ByteOrder.LITTLE_ENDIAN);
        header.putInt(MAGIC)
                .putShort(FORMAT_VERSION)
                .putInt(shardId)
                .putLong(sequence)
                .putLong(recordCount)
                .putLong(createdAtMillis)
                .putInt(payload.length)
                .put(stateHash);

        CRC32C crc32c = new CRC32C();
        crc32c.update(headerBytes, 0, headerBytes.length);
        crc32c.update(payload, 0, payload.length);
        byte[] checksum = ByteBuffer.allocate(CHECKSUM_LENGTH)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt((int) crc32c.getValue())
                .array();

        Path temp = dir.resolve("snapshot.dat.tmp." + ProcessHandle.current().pid()
                + "." + System.nanoTime());
        try (FileChannel channel = FileChannel.open(
                temp,
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE)) {
            writeFully(channel, ByteBuffer.wrap(headerBytes));
            writeFully(channel, ByteBuffer.wrap(payload));
            writeFully(channel, ByteBuffer.wrap(checksum));
            channel.force(true);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to write snapshot temp file", e);
        }
        moveAtomically(temp, snapshotFile);

        writeManifest(sequence, stateHash, crc32c.getValue());
        return new Snapshot(
                shardId, sequence, recordCount, createdAtMillis, stateHash, payload);
    }

    private void writeManifest(long sequence, byte[] stateHash, long checksum) {
        String content = "shardId=" + shardId
                + "\nsequence=" + sequence
                + "\nstateHash=" + toHex(stateHash)
                + "\nchecksum=" + checksum
                + "\n";
        Path temp = dir.resolve("snapshot.manifest.tmp." + System.nanoTime());
        try {
            Files.writeString(temp, content, StandardCharsets.UTF_8);
            moveAtomically(temp, manifestFile);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to write snapshot manifest", e);
        }
    }

    /** @return snapshot or {@code null} when no snapshot exists; throws on corruption. */
    public Snapshot load() {
        if (!Files.exists(snapshotFile)) {
            return null;
        }
        byte[] bytes;
        try {
            bytes = Files.readAllBytes(snapshotFile);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to read snapshot", e);
        }
        if (bytes.length < HEADER_LENGTH + CHECKSUM_LENGTH) {
            throw new WalCorruptionException("snapshot too short: " + bytes.length);
        }
        ByteBuffer header = ByteBuffer.wrap(bytes, 0, HEADER_LENGTH).order(ByteOrder.LITTLE_ENDIAN);
        int magic = header.getInt();
        short version = header.getShort();
        int snapshotShardId = header.getInt();
        long sequence = header.getLong();
        long recordCount = header.getLong();
        long createdAtMillis = header.getLong();
        int payloadLength = header.getInt();
        byte[] stateHash = new byte[STATE_HASH_LENGTH];
        header.get(stateHash);

        if (magic != MAGIC || version != FORMAT_VERSION || snapshotShardId != shardId) {
            throw new WalCorruptionException("invalid snapshot header");
        }
        if (payloadLength < 0 || bytes.length != HEADER_LENGTH + payloadLength + CHECKSUM_LENGTH) {
            throw new WalCorruptionException("invalid snapshot payload length: " + payloadLength);
        }
        byte[] payload = new byte[payloadLength];
        System.arraycopy(bytes, HEADER_LENGTH, payload, 0, payloadLength);
        int storedCrc = ByteBuffer.wrap(bytes, HEADER_LENGTH + payloadLength, CHECKSUM_LENGTH)
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt();

        CRC32C crc32c = new CRC32C();
        crc32c.update(bytes, 0, HEADER_LENGTH);
        crc32c.update(payload, 0, payload.length);
        if ((int) crc32c.getValue() != storedCrc) {
            throw new WalCorruptionException("snapshot CRC mismatch");
        }
        if (!MessageDigest.isEqual(sha256(payload), stateHash)) {
            throw new WalCorruptionException("snapshot state hash mismatch");
        }
        return new Snapshot(
                snapshotShardId, sequence, recordCount, createdAtMillis, stateHash, payload);
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    private static void moveAtomically(Path source, Path target) {
        try {
            Files.move(
                    source,
                    target,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            try {
                Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException ioException) {
                throw new UncheckedIOException("failed to move snapshot file", ioException);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("failed to move snapshot file", e);
        }
    }

    private static byte[] sha256(byte[] payload) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(payload);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    private static String toHex(byte[] bytes) {
        StringBuilder builder = new StringBuilder(bytes.length * 2);
        for (byte value : bytes) {
            builder.append(Character.forDigit((value >> 4) & 0x0F, 16));
            builder.append(Character.forDigit(value & 0x0F, 16));
        }
        return builder.toString();
    }

    public Path snapshotFile() {
        return snapshotFile;
    }

    public Path manifestFile() {
        return manifestFile;
    }
}