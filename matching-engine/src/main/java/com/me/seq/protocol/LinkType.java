package com.me.seq.protocol;

public enum LinkType {
    FREEZE(1, ModuleId.ORDER, ModuleId.ACCOUNT),
    FREEZE_ACK(2, ModuleId.ACCOUNT, ModuleId.ORDER),
    SETTLE(3, ModuleId.ORDER, ModuleId.ACCOUNT),
    SETTLE_ACK(4, ModuleId.ACCOUNT, ModuleId.ORDER),
    DEPOSIT(5, ModuleId.ADMIN, ModuleId.ACCOUNT),
    DEPOSIT_ACK(6, ModuleId.ACCOUNT, ModuleId.ADMIN),
    /**
     * 账户模块自身的“输入应用顺序”journal。没有真实接收方；这里把 receiver 设为 ORDER，
     * 只是让它落进 {@code order/} 目录，与 ACCOUNT 模块的 FREEZE_ACK / SETTLE_ACK 共享
     * 同一个 {@code orderLogSeq}，从而可以按 logSeq 单调分页读取。
     */
    ACCOUNT_APPLIED(7, ModuleId.ACCOUNT, ModuleId.ORDER);

    private final int id;
    private final ModuleId sender;
    private final ModuleId receiver;

    LinkType(int id, ModuleId sender, ModuleId receiver) {
        this.id = id;
        this.sender = sender;
        this.receiver = receiver;
    }

    public int id() {
        return id;
    }

    public ModuleId sender() {
        return sender;
    }

    public ModuleId receiver() {
        return receiver;
    }

    public static LinkType fromId(int id) {
        return switch (id) {
            case 1 -> FREEZE;
            case 2 -> FREEZE_ACK;
            case 3 -> SETTLE;
            case 4 -> SETTLE_ACK;
            case 5 -> DEPOSIT;
            case 6 -> DEPOSIT_ACK;
            case 7 -> ACCOUNT_APPLIED;
            default -> throw new IllegalArgumentException("unknown link type: " + id);
        };
    }

    /** 一个模块的出站链路。 */
    public static LinkType[] outboundOf(ModuleId module) {
        return switch (module) {
            case ORDER -> new LinkType[]{FREEZE, SETTLE};
            case ACCOUNT -> new LinkType[]{FREEZE_ACK, SETTLE_ACK, DEPOSIT_ACK,
                    ACCOUNT_APPLIED};
            case ADMIN -> new LinkType[]{DEPOSIT};
        };
    }
}
