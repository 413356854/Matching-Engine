package com.exchange.shadow.reconcile;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class ReconcilerTest {

    @Test
    void comparesStateHashDeterministically() {
        byte[] state = "same-state".getBytes(StandardCharsets.UTF_8);
        Reconciler.Result match = Reconciler.compare(state, state.clone());
        assertThat(match.match()).isTrue();
        assertThat(match.primaryHash()).isEqualTo(match.shadowHash()).hasSize(64);

        Reconciler.Result mismatch =
                Reconciler.compare(state, "different".getBytes(StandardCharsets.UTF_8));
        assertThat(mismatch.match()).isFalse();
        assertThat(mismatch.primaryHash()).isNotEqualTo(mismatch.shadowHash());
    }
}