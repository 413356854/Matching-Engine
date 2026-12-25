package com.exchange.websocket.service;

import com.exchange.common.market.OrderBookSnapshot;

/**
 * 盘口快照队列消费后的处理回调。
 *
 * <p>{@code position} 是该消息在盘口快照流中的 Aeron 位置，可用于观测消费进度。</p>
 */
@FunctionalInterface
public interface OrderBookSnapshotHandler {

    /**
     * @param slot     Order Slot（产生该快照的 Slot）
     * @param position 该消息在盘口快照流中的 Aeron 位置
     * @param snapshot 解码后的盘口快照
     */
    void onSnapshot(int slot, long position, OrderBookSnapshot snapshot);
}
