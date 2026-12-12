package com.exchange.transport;

/**
 * Aeron channel/stream-id registry (v1.3: order module contains the matching engine,
 * so there is no coordinator→matching stream; order/account freeze and settlement are
 * separated by stream id).
 */
public final class AeronStreams {

    public static final String IPC = "aeron:ipc";

    /** Gateway → Order: 委托请求 / 撤单 / 改单. */
    public static final int GATEWAY_TO_ORDER = 1001;
    /** Order → Account: 冻结/解冻请求. */
    public static final int ORDER_TO_ACCOUNT_FREEZE = 1002;
    /** Account → Order: FreezeAck / UnfreezeAck. */
    public static final int ACCOUNT_TO_ORDER_FREEZE_ACK = 1003;
    /** Order → Account: 成交结算请求. */
    public static final int ORDER_TO_ACCOUNT_SETTLEMENT = 1004;
    /** Account → Order: SettlementAck. */
    public static final int ACCOUNT_TO_ORDER_SETTLEMENT_ACK = 1005;
    /** Order → MarketData: 已提交事件. */
    public static final int ORDER_TO_MARKETDATA = 1006;
    /** Order → Gateway: 订单/成交回报. */
    public static final int ORDER_TO_GATEWAY = 1007;
    /** Primary → 同机 Shadow. */
    public static final int PRIMARY_TO_LOCAL_SHADOW = 2001;
    /** Primary → 远程 Shadow. */
    public static final int PRIMARY_TO_REMOTE_SHADOW = 2002;

    private AeronStreams() {
    }
}