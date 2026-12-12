package com.exchange.bootstrap.config;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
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
}