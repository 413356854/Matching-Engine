package com.me.seq.protocol;

public enum RecordType {
    INPUT_APPLIED(1),
    CONTROL(2),
    SNAPSHOT(3),
    PUBLISHED(4);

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
            default -> throw new IllegalArgumentException("unknown record type: " + id);
        };
    }
}
