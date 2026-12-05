package com.me.seq.protocol;

public enum RecordType {
    INPUT_APPLIED(1),
    CONTROL(2),
    SNAPSHOT(3),
    PUBLISHED(4),
    /**
     * 账户模块的“输入应用顺序”journal：记录 (account opSeq → 输入链路 linkType/linkSeq)。
     * 没有出站消息，仅用于重放时恢复 FREEZE / SETTLE 跨链路的原始执行顺序。
     */
    APPLY_ORDER(5);

    private final int id;

    RecordType(int id) {
        this.id = id;
    }

    public int id() {
        return id;
    }

    public static RecordType fromId(int id) {
        return switch (id) {
            case 1 -> INPUT_APPLIED;
            case 2 -> CONTROL;
            case 3 -> SNAPSHOT;
            case 4 -> PUBLISHED;
            case 5 -> APPLY_ORDER;
            default -> throw new IllegalArgumentException("unknown record type: " + id);
        };
    }
}
