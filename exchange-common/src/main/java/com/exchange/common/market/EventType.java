package com.exchange.common.market;

/** Internal event type ids (SBE template ids are defined in the schema). */
public final class EventType {

    public static final byte NEW_ORDER = 1;
    public static final byte CANCEL_ORDER = 2;
    public static final byte MODIFY_ORDER = 3;
    public static final byte ORDER_ACCEPTED = 4;
    public static final byte ORDER_REJECTED = 5;
    public static final byte ORDER_UPDATE = 6;
    public static final byte TRADE = 7;
    public static final byte FREEZE_REQUEST = 8;
    public static final byte FREEZE_ACK = 9;
    public static final byte SETTLEMENT_REQUEST = 10;
    public static final byte SETTLEMENT_ACK = 11;

    private EventType() {
    }
}