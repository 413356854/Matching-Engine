package com.exchange.wal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/** WAL directory/segment helpers. Segment file name: {@code wal-000000000123.log}. */
public final class WalFiles {

    private WalFiles() {
    }

    public static Path segmentPath(Path dir, int index) {
        return dir.resolve(String.format("wal-%012d.log", index));
    }

    public static int segmentIndex(Path file) {
        String name = file.getFileName().toString();
        if (!name.startsWith("wal-") || !name.endsWith(".log")) {
            throw new IllegalArgumentException("not a WAL segment: " + file);
        }
        return Integer.parseInt(name.substring(4, name.length() - 4));
    }

    public static List<Path> segments(Path dir) {
        if (!Files.isDirectory(dir)) {
            return List.of();
        }
        try (Stream<Path> stream = Files.list(dir)) {
            List<Path> files = new ArrayList<>();
            stream.filter(path -> {
                        String name = path.getFileName().toString();
                        return name.startsWith("wal-") && name.endsWith(".log");
                    })
                    .forEach(files::add);
            files.sort(Comparator.comparingInt(WalFiles::segmentIndex));
            return files;
        } catch (IOException e) {
            throw new UncheckedIOException("failed to list WAL segments: " + dir, e);
        }
    }

    public static void truncate(Path file, long size) {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.truncate(size);
            channel.force(true);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to truncate WAL segment: " + file, e);
        }
    }

    public static void ensureDirectory(Path dir) {
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to create WAL directory: " + dir, e);
        }
    }

    public static long size(Path file) {
        try {
            return Files.size(file);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to read WAL size: " + file, e);
        }
    }
}