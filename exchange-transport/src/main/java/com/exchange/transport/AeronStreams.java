package com.exchange.transport;

/** Aeron channel/stream-id registry (see development plan section 4.6). */
public final class AeronStreams {

    public static final String IPC = "aeron:ipc";

    public static final int GATEWAY_TO_COORDINATOR = 1001;
    public static final int COORDINATOR_TO_ACCOUNT = 1002;
    public static final int ACCOUNT_TO_COORDINATOR = 1003;
    public static final int COORDINATOR_TO_MATCHING = 1004;
    public static final int MATCHING_TO_ACCOUNT = 1005;
    public static final int COMMITTED_EVENTS_TO_MARKETDATA = 1006;
    public static final int COORDINATOR_TO_GATEWAY = 1007;
    public static final int PRIMARY_TO_LOCAL_SHADOW = 2001;
    public static final int PRIMARY_TO_REMOTE_SHADOW = 2002;

    private AeronStreams() {
    }
}