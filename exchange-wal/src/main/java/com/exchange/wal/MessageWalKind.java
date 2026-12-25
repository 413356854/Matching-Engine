package com.exchange.wal;

/** 队列消息 WAL 的种类（决定 WAL 根目录下的子目录与文件前缀）。 */
public enum MessageWalKind {

    /** Order 链路消息（Gateway 新单/撤单 + Account 冻结回执）。 */
    ORDER("order"),
    /** Account 链路消息（Order 冻结/解冻/结算 + Admin 充值）。 */
    ACCOUNT("account");

    private final String directoryName;

    MessageWalKind(String directoryName) {
        this.directoryName = directoryName;
    }

    public String directoryName() {
        return directoryName;
    }
}
