package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Arrays;
import org.junit.jupiter.api.Test;

/** Account WAL 批级连续缓冲：追加切片、池复用与两方引用释放。 */
class WalBatchPayloadTest {

    @Test
    void appendsSlicesAndReusesPooledBufferOnlyAfterBothReferencesReleased() {
        WalBatchPayloadPool pool = new WalBatchPayloadPool();
        WalBatchPayload payload = pool.acquireEmpty();
        byte[] source = new byte[] {9, 1, 2, 3, 4, 5, 8};
        payload.append(source, 1, 3);
        payload.append(source, 4, 2);
        assertThat(payload.count()).isEqualTo(2);
        assertThat(payload.dataLength()).isEqualTo(5);
        assertThat(payload.offsets()).startsWith(0, 3, 5);
        assertThat(Arrays.copyOfRange(payload.data(), 0, payload.offsets()[1]))
                .containsExactly(1, 2, 3);
        assertThat(Arrays.copyOfRange(
                payload.data(), payload.offsets()[1], payload.offsets()[2]))
                .containsExactly(4, 5);

        payload.prepareHandoff();
        payload.release();
        assertThat(pool.pooledCount()).isZero();
        payload.release();
        assertThat(pool.pooledCount()).isEqualTo(1);
        assertThatThrownBy(payload::release)
                .isInstanceOf(IllegalStateException.class);

        WalBatchPayload reused = pool.acquireEmpty();
        assertThat(reused).isSameAs(payload);
        assertThat(reused.count()).isZero();
        assertThat(reused.dataLength()).isZero();
        assertThat(reused.offsets()[0]).isZero();
        reused.append(source, 0, 1);
        reused.prepareHandoff();
        reused.release();
        reused.release();
        assertThat(pool.pooledCount()).isEqualTo(1);
    }

    @Test
    void rejectsInvalidSlicesAndEmptyHandoff() {
        WalBatchPayload payload = new WalBatchPayloadPool().acquireEmpty();
        assertThatThrownBy(() -> payload.append(null, 0, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> payload.append(new byte[2], 1, 2))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> payload.append(new byte[2], 0, -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(payload::prepareHandoff)
                .isInstanceOf(IllegalStateException.class);
    }
}
