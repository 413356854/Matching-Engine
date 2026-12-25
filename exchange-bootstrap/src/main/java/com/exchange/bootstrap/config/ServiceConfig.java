package com.exchange.bootstrap.config;

import com.exchange.common.ServiceMode;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Properties;

/** Loads {@code config/<service>.properties} with sane defaults. */
public final class ServiceConfig {

    private final Properties properties;

    private ServiceConfig(Properties properties) {
        this.properties = properties;
    }

    public static ServiceConfig load(String service) {
        Properties properties = new Properties();
        Path file = Path.of("config", service + ".properties");
        if (Files.isRegularFile(file)) {
            try (InputStream in = Files.newInputStream(file)) {
                properties.load(in);
            } catch (IOException e) {
                throw new UncheckedIOException("failed to load " + file, e);
            }
        }
        return new ServiceConfig(properties);
    }

    public String get(String key, String defaultValue) {
        String value = System.getProperty(key);
        if (value == null) {
            value = properties.getProperty(key);
        }
        return value == null || value.isBlank() ? defaultValue : value.trim();
    }

    public int getInt(String key, int defaultValue) {
        return Integer.parseInt(get(key, Integer.toString(defaultValue)));
    }

    public boolean getBoolean(String key, boolean defaultValue) {
        return Boolean.parseBoolean(get(key, Boolean.toString(defaultValue)));
    }

    /**
     * 服务运行模式（{@code production} / {@code backup}）。优先级：
     * 系统属性 {@code service.mode} → 系统属性 {@code <service>.mode} →
     * 配置文件 {@code service.mode} → 配置文件 {@code <service>.mode} → 默认 production。
     */
    public ServiceMode runtimeMode(String service) {
        String raw = System.getProperty("service.mode");
        if (raw == null || raw.isBlank()) {
            raw = System.getProperty(service + ".mode");
        }
        if (raw == null || raw.isBlank()) {
            raw = properties.getProperty("service.mode");
        }
        if (raw == null || raw.isBlank()) {
            raw = properties.getProperty(service + ".mode");
        }
        return ServiceMode.parse(raw);
    }

    /**
     * 读取带字节后缀的配置值（如 {@code 8m}、{@code 64k}、{@code 1g}）；无后缀按字节解析。
     * 1k=1024，1m=1024*1024，1g=1024*1024*1024。
     */
    public int getSize(String key, int defaultValue) {
        String raw = get(key, null);
        return raw == null ? defaultValue : parseSize(key, raw);
    }

    static int parseSize(String key, String raw) {
        String value = raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
        if (value.isEmpty()) {
            throw new IllegalArgumentException("empty size for " + key);
        }
        long multiplier = 1L;
        char suffix = value.charAt(value.length() - 1);
        if (suffix == 'k' || suffix == 'm' || suffix == 'g') {
            multiplier = switch (suffix) {
                case 'k' -> 1_024L;
                case 'm' -> 1_024L * 1_024L;
                default -> 1_024L * 1_024L * 1_024L;
            };
            value = value.substring(0, value.length() - 1).trim();
        }
        long number;
        try {
            number = Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "invalid size for " + key + ": " + raw, e);
        }
        long bytes = number * multiplier;
        if (number < 0L || bytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "size out of int range for " + key + ": " + raw);
        }
        return (int) bytes;
    }
}