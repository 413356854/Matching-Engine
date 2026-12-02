package com.me.order.mq.aeron;

/**
 * 清算 offer 的业务发送入口。
 *
 * <p>{@link OrderSettlementOfferSender} 只按入队顺序取出纯数据 {@link PendingSettlement}；
 * 编码（Fory 账单 / WAL / 2004 帧）与发送顺序由 {@code OrderOperationServiceImpl.offerSettle}
 * 在 sender 线程完成，ack / 撤单 handler 不再持锁编码。
 */
public interface OrderSettlementOfferHandler {

    void offerSettle(PendingSettlement settlement);
}
