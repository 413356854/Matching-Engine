package com.exchange.wal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

final class WalTestSupport {

    private WalTestSupport() {
    }

    static byte[] payload(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    static Path lastSegment(Path dir) {
        var segments = WalFiles.segments(dir);
        if (segments.isEmpty()) {
            throw new IllegalStateException("no WAL segments in " + dir);
        }
        return segments.get(segments.size() - 1);
    }

    static void flipByte(Path file, long offset) throws IOException {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer buffer = ByteBuffer.allocate(1);
            int read = channel.read(buffer, offset);
            if (read != 1) {
                throw new IOException("cannot read byte at " + offset);
            }
            byte value = buffer.array()[0];
            buffer.clear();
            buffer.put((byte) (value ^ 0x5A));
            buffer.flip();
            channel.write(buffer, offset);
            channel.force(true);
        }
    }

    static void appendBytes(Path file, byte[] bytes) throws IOException {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            channel.write(ByteBuffer.wrap(bytes));
            channel.force(true);
        }
    }

    static void truncate(Path file, long size) throws IOException {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.truncate(size);
            channel.force(true);
        }
    }
}