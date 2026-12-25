package com.exchange.bootstrap.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.ServiceMode;
import org.junit.jupiter.api.Test;

class ServiceConfigTest {

    @Test
    void parsesByteSizesWithBinarySuffixes() {
        assertThat(ServiceConfig.parseSize("aeron.ipc.term.buffer.length", "8m"))
                .isEqualTo(8 * 1024 * 1024);
        assertThat(ServiceConfig.parseSize("x", "8M")).isEqualTo(8 * 1024 * 1024);
        assertThat(ServiceConfig.parseSize("x", "64k")).isEqualTo(64 * 1024);
        assertThat(ServiceConfig.parseSize("x", "1g")).isEqualTo(1024 * 1024 * 1024);
        assertThat(ServiceConfig.parseSize("x", "8388608")).isEqualTo(8 * 1024 * 1024);
    }

    @Test
    void rejectsInvalidOrOutOfRangeSizes() {
        assertThatThrownBy(() -> ServiceConfig.parseSize("x", ""))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ServiceConfig.parseSize("x", "8x"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ServiceConfig.parseSize("x", "-1"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ServiceConfig.parseSize("x", "3g"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void resolvesRuntimeModeFromSystemPropertiesAndValidatesValues() {
        String oldServiceMode = System.getProperty("service.mode");
        String oldOrderMode = System.getProperty("order.mode");
        try {
            System.clearProperty("service.mode");
            System.clearProperty("order.mode");
            ServiceConfig config = ServiceConfig.load("order");
            assertThat(config.runtimeMode("order")).isEqualTo(ServiceMode.PRODUCTION);

            System.setProperty("order.mode", "backup");
            assertThat(config.runtimeMode("order")).isEqualTo(ServiceMode.BACKUP);

            System.setProperty("service.mode", "production");
            assertThat(config.runtimeMode("order")).isEqualTo(ServiceMode.PRODUCTION);

            System.setProperty("service.mode", "backup");
            assertThat(config.runtimeMode("order").isBackup()).isTrue();
        } finally {
            restore("service.mode", oldServiceMode);
            restore("order.mode", oldOrderMode);
        }
        assertThat(ServiceMode.parse("backup")).isEqualTo(ServiceMode.BACKUP);
        assertThat(ServiceMode.parse("")).isEqualTo(ServiceMode.PRODUCTION);
        assertThatThrownBy(() -> ServiceMode.parse("unknown"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }
}
