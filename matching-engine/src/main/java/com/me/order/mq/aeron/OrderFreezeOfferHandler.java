package com.me.order.mq.aeron;

import com.me.aeron.PendingOffer;

/**
 * 下单冻结 offer 的业务发送入口。
 *
 * <p>{@link OrderFreezeOfferSender} 只负责按入队顺序取出纯数据 {@link PendingOffer}；
 * 真正的发送顺序与阶段指标由 {@code OrderOperationServiceImpl.offerFreeze} 完成。
 */
public interface OrderFreezeOfferHandler {

    void offerFreeze(PendingOffer offer);
}
