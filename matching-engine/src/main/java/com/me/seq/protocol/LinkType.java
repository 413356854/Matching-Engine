package com.me.seq.protocol;

public enum LinkType {
    FREEZE(1, ModuleId.ORDER, ModuleId.ACCOUNT),
    FREEZE_ACK(2, ModuleId.ACCOUNT, ModuleId.ORDER),
    SETTLE(3, ModuleId.ORDER, ModuleId.ACCOUNT),
    SETTLE_ACK(4, ModuleId.ACCOUNT, ModuleId.ORDER),
    DEPOSIT(5, ModuleId.ADMIN, ModuleId.ACCOUNT),
    DEPOSIT_ACK(6, ModuleId.ACCOUNT, ModuleId.ADMIN);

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
            default -> throw new IllegalArgumentException("unknown link type: " + id);
        };
    }

    /** 一个模块的出站链路。 */
    public static LinkType[] outboundOf(ModuleId module) {
        return switch (module) {
            case ORDER -> new LinkType[]{FREEZE, SETTLE};
            case ACCOUNT -> new LinkType[]{FREEZE_ACK, SETTLE_ACK, DEPOSIT_ACK};
            case ADMIN -> new LinkType[]{DEPOSIT};
        };
    }
}
