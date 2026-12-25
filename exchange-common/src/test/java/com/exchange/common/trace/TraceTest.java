package com.exchange.common.trace;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.locks.LockSupport;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TraceTest {

    @BeforeEach
    void enable() {
        Trace.setEnabledForTests(true);
        Trace.setSampleEveryForTests(1);
        Trace.resetForTests();
    }

    @AfterEach
    void restore() {
        Trace.setEnabledForTests(false);
        Trace.setSampleEveryForTests(1);
        Trace.resetForTests();
    }

    @Test
    void recordsNestedScopesWithExclusiveTime() {
        try (TraceScope outer = Trace.root("outer")) {
            try (TraceScope inner = Trace.open("inner")) {
                LockSupport.parkNanos(20_000_000L);
            }
            Trace.record("synthetic", 3_000_000L);
        }

        String json = Trace.json();
        long[] outer = timings(json, "outer");
        long[] inner = timings(json, "inner");
        assertThat(outer[0]).isEqualTo(1L);
        assertThat(inner[0]).isEqualTo(1L);
        assertThat(outer[1]).isGreaterThan(outer[2] + 5_000_000L);
        assertThat(json).contains("\"name\":\"synthetic\"", "\"count\":1");
    }

    @Test
    void disabledTraceIsNoop() {
        Trace.setEnabledForTests(false);
        try (TraceScope ignored = Trace.root("disabled")) {
            Trace.record("disabled", 1_000L);
        }
        assertThat(Trace.json()).contains("\"enabled\":false", "\"scopes\":[]");
    }

    @Test
    void openWithoutRootIsNoop() {
        try (TraceScope ignored = Trace.open("orphan")) {
        }
        Trace.record("async-record", 1_000L);
        assertThat(Trace.json())
                .doesNotContain("\"name\":\"orphan\"")
                .contains("\"name\":\"async-record\"");
    }

    @Test
    void samplesRootsAndSuppressesNestedScopesForUnsampledMessages() {
        Trace.setSampleEveryForTests(3);
        for (int i = 0; i < 9; i++) {
            try (TraceScope root = Trace.rootSampled("sampled")) {
                try (TraceScope nested = Trace.open("sampled-child")) {
                    LockSupport.parkNanos(1_000_000L);
                }
            }
        }
        String json = Trace.json();
        assertThat(json).contains("\"sampleEvery\":3");
        assertThat(timings(json, "sampled")[0]).isEqualTo(3L);
        assertThat(timings(json, "sampled-child")[0]).isEqualTo(3L);
    }

    private static long[] timings(String json, String name) {
        Matcher matcher = Pattern.compile(
                "\"name\":\"" + Pattern.quote(name)
                        + "\",\"count\":(\\d+),\"totalMs\":([0-9.]+),\"exclusiveMs\":([0-9.]+)")
                .matcher(json);
        assertThat(matcher.find()).as("scope %s in %s", name, json).isTrue();
        return new long[] {
                Long.parseLong(matcher.group(1)),
                Math.round(Double.parseDouble(matcher.group(2)) * 1_000_000.0),
                Math.round(Double.parseDouble(matcher.group(3)) * 1_000_000.0)
        };
    }
}
