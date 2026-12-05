package com.me.aeron;

import com.me.account.dto.AeronDepositCommandsBatch;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettlementCommand;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.shared.event.FundsLogType;
import com.me.shared.event.FundsOp;
import com.me.shared.event.OrderFreezeResultEvent;
import com.me.shared.gateway.AeronAction;
import com.me.shared.gateway.AeronOrderAck;
import com.me.shared.gateway.AeronOrderRequest;
import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderType;
import org.apache.fory.Fory;

/**
 * Aeron 消息的 Fory 实例工厂与类注册表。
 *
 * <p>Aeron 与 Kafka 使用两套独立的 Fory 注册表：Kafka 的 ID（{@code KafkaFory}）已经上线，
 * 这里只注册 WS 交易契约，避免两个协议互相牵制。ID 一旦上线必须保持稳定。
 *
 * <p>Fory 实例不是线程安全的；调用方必须为每个发布 / 消费线程创建独立实例。
 */
public final class AeronFory {

    private AeronFory() {
    }

    /** 创建一个独立的 Fory 实例；调用方必须保证同一实例不被并发使用。 */
    public static Fory newFory() {
        Fory fory = Fory.builder()
                .withXlang(false)
                .requireClassRegistration(true)
                .withRefTracking(false)
                .build();

        fory.register(AeronOrderRequest.class, 1);
        fory.register(AeronOrderAck.class, 2);
        fory.register(AeronAction.class, 3);
        fory.register(OrderSide.class, 4);
        fory.register(OrderType.class, 5);

        // 委托 → 账户冻结账单；ID 一旦上线必须保持稳定。
        fory.register(AeronFreezeCommandsBatch.class, 10);
        fory.register(FundsCommand.class, 11);
        fory.register(FundsLogType.class, 12);
        fory.register(FundsOp.class, 13);

        // 账户 → 委托冻结回执。
        fory.register(AeronFreezeResultBatch.class, 14);
        fory.register(OrderFreezeResultEvent.class, 15);

        // 委托 → 账户清算账单。
        fory.register(AeronSettlementBatch.class, 16);
        fory.register(TradeSettlementCommand.class, 17);
        fory.register(TradeSettlementCommand.SettlementLeg.class, 18);

        // admin → 账户充值 / 提现账单。
        fory.register(AeronDepositCommandsBatch.class, 19);
        return fory;
    }
}
