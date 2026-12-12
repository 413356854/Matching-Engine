package com.exchange.common;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class ExchangeInfoTest {

    @Test
    void bannerContainsNameAndVersion() {
        assertThat(ExchangeInfo.banner())
                .isEqualTo("Matching Flash 1.0.0-SNAPSHOT");
    }
}