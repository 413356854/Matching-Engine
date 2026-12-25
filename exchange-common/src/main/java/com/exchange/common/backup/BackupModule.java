package com.exchange.common.backup;

/** 需要备份回放的内存模块。 */
public enum BackupModule {

    ORDER("ORDER"),
    ACCOUNT("ACCOUNT");

    private final String code;

    BackupModule(String code) {
        this.code = code;
    }

    public String code() {
        return code;
    }

    public static BackupModule of(String raw) {
        if (raw == null) {
            throw new IllegalArgumentException("backup module must not be null");
        }
        String value = raw.trim();
        for (BackupModule module : values()) {
            if (module.code.equalsIgnoreCase(value)) {
                return module;
            }
        }
        throw new IllegalArgumentException("unknown backup module: " + raw);
    }
}
