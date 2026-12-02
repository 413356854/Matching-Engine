package com.me.seq.protocol;

public enum ModuleId {
    ORDER(1),
    ACCOUNT(2),
    ADMIN(3);

    private final int id;

    ModuleId(int id) {
        this.id = id;
    }

    public int id() {
        return id;
    }

    public static ModuleId fromId(int id) {
        return switch (id) {
            case 1 -> ORDER;
            case 2 -> ACCOUNT;
            case 3 -> ADMIN;
            default -> throw new IllegalArgumentException("unknown module id: " + id);
        };
    }

}
