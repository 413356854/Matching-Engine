package com.exchange.history;

/**
 * 某个 Aeron 源 Stream 在 Archive 中的回放位点。
 *
 * @param streamId    源 Stream ID（{@code order-slot-N-history-aeron} 1300+N、
 *                    {@code order-slot-N-trade-aeron} 1400+N 或
 *                    {@code account-funds-flow-aeron} 1600）
 * @param kind        流类型（{@link #KIND_ORDER_HISTORY} / {@link #KIND_TRADE} /
 *                    {@link #KIND_FUNDS_FLOW}）
 * @param recordingId 当前读取的 Archive recordingId
 * @param position    下一条待消费消息在 recording 中的起始位置（字节）
 */
public record AeronCheckpoint(int streamId, String kind, long recordingId, long position) {

    public static final String KIND_ORDER_HISTORY = "ORDER_HISTORY";
    public static final String KIND_TRADE = "TRADE";
    public static final String KIND_FUNDS_FLOW = "FUNDS_FLOW";

    public AeronCheckpoint {
        if (streamId <= 0) {
            throw new IllegalArgumentException("streamId must be > 0: " + streamId);
        }
        if (kind == null || kind.isBlank()) {
            throw new IllegalArgumentException("kind must not be blank");
        }
        if (recordingId < 0) {
            throw new IllegalArgumentException("recordingId must be >= 0: " + recordingId);
        }
        if (position < 0) {
            throw new IllegalArgumentException("position must be >= 0: " + position);
        }
    }
}
