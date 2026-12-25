package com.exchange.wal.aeron;

import com.exchange.common.rpc.OrderSlotBatchCodec;
import io.aeron.ReservedValueSupplier;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * {@code flush.offer} 递归诊断探针（仅在 {@code -Dexchange.offer.breakdown=true} 时启用）。
 *
 * <p>Aeron {@code ConcurrentPublication.offer} 对大于 {@code maxPayloadLength} 的消息会走
 * {@code appendFragmentedMessage}：每个 fragment 依次执行
 * {@code HeaderWriter.write -> termBuffer.putBytes(copyMemory) -> frameFlags ->
 * ReservedValueSupplier -> frameLengthOrdered}。本探针通过两个只读回调拆分每次
 * {@code Publication.offer} 调用的墙钟时间：</p>
 * <ul>
 *   <li>{@link TimedBuffer#addressOffset()}：Aeron 调用 srcBuffer.byteArray()/addressOffset()
 *       后立刻执行 copyMemory，因此在 addressOffset() 返回前打点；</li>
 *   <li>{@link ReservedValueSupplier}：Aeron 在 copyMemory 与 frameFlags 之后、frameLengthOrdered
 *       之前调用该回调（传入 term buffer/帧偏移/帧长），在此打点；</li>
 * </ul>
 * <p>由此得到每次 attempt 的：</p>
 * <ul>
 *   <li>{@code offer.setup}：attempt 开始到首个 fragment 的 addressOffset 打点（offer 入口、
 *       fragment 计算、首帧 HeaderWriter.write 与 putBytes 入口）；</li>
 *   <li>{@code offer.copy}：每个 fragment 的 addressOffset 打点 -> supplier 打点
 *       （即 {@code UnsafeApi.copyMemory} 拷贝 + frameFlags + supplier 调用；count = fragment 数）；</li>
 *   <li>{@code offer.frame}：上一个 fragment 的 supplier 打点 -> 下一个 fragment 的
 *       addressOffset 打点（frameLengthOrdered、循环、下一帧 HeaderWriter.write 与 putBytes 入口；
 *       count = fragment 数 - 1）；</li>
 *   <li>{@code offer.tail}：最后一个 fragment 的 supplier 打点 -> offer 返回（末帧 frameLengthOrdered
 *       与返回/position 收尾）。</li>
 * </ul>
 *
 * <p>supplier 返回原 reservedValue（offset+24 的 little-endian long）并写回同一值，不改变帧内容；
 * 每个 fragment 多出 2~3 次 {@code System.nanoTime()} 与一次 getLong/putLong，属于诊断模式开销，
 * 默认关闭时 {@code WalService.offer} 仍走原始 {@code publication.offer(buffer, offset, length)} 路径。</p>
 */
final class OfferBreakdownProbe {

    private final OrderWalConsumerStats stats;
    private final TimedBuffer buffer = new TimedBuffer();
    private final ReservedValueSupplier supplier = this::reservedValue;
    private OrderSlotBatchCodec.Lane lane;
    private long attemptStartNanos;
    private long previousAddressNanos = -1L;
    private long previousSupplierNanos = -1L;
    private int fragments;
    private boolean active;

    OfferBreakdownProbe(OrderWalConsumerStats stats) {
        if (stats == null) {
            throw new IllegalArgumentException("stats must not be null");
        }
        this.stats = stats;
    }

    /** 包装本批次的源 payload；返回的 buffer 传给带 reservedValueSupplier 的 offer 重载。 */
    UnsafeBuffer bufferFor(byte[] payload) {
        buffer.wrap(payload);
        return buffer;
    }

    ReservedValueSupplier supplier() {
        return supplier;
    }

    void startAttempt(OrderSlotBatchCodec.Lane lane, long startNanos) {
        this.lane = lane;
        this.attemptStartNanos = startNanos;
        this.previousAddressNanos = -1L;
        this.previousSupplierNanos = -1L;
        this.fragments = 0;
        this.active = true;
    }

    void endAttempt(long endNanos) {
        if (!active) {
            return;
        }
        if (previousSupplierNanos >= 0L) {
            stats.recordOfferTail(lane, endNanos - previousSupplierNanos);
        }
        if (fragments > 0) {
            stats.recordOfferFragments(lane, fragments);
        }
        active = false;
        previousAddressNanos = -1L;
        previousSupplierNanos = -1L;
        fragments = 0;
    }

    private void onBeforeCopy() {
        if (!active) {
            return;
        }
        long now = System.nanoTime();
        if (previousSupplierNanos >= 0L) {
            stats.recordOfferFrame(lane, now - previousSupplierNanos);
        } else if (previousAddressNanos < 0L) {
            stats.recordOfferSetup(lane, now - attemptStartNanos);
        }
        previousAddressNanos = now;
    }

    private long reservedValue(DirectBuffer termBuffer, int frameOffset, int frameLength) {
        long now = System.nanoTime();
        if (active) {
            if (previousAddressNanos >= 0L) {
                stats.recordOfferCopy(lane, now - previousAddressNanos);
            }
            previousAddressNanos = -1L;
            previousSupplierNanos = now;
            fragments++;
        }
        return termBuffer.getLong(frameOffset + 24, ByteOrder.LITTLE_ENDIAN);
    }

    private final class TimedBuffer extends UnsafeBuffer {
        @Override
        public long addressOffset() {
            onBeforeCopy();
            return super.addressOffset();
        }
    }
}
