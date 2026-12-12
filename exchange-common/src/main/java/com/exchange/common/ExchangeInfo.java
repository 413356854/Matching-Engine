package com.exchange.common;

/** Minimal project metadata shared by all modules (phase 0 skeleton). */
public final class ExchangeInfo {
    public static final String GROUP_ID = "com.exchange";
    public static final String NAME = "Matching Flash";
    public static final String VERSION = "1.0.0-SNAPSHOT";

    private ExchangeInfo() {
    }

    public static String banner() {
        return NAME + " " + VERSION;
    }
}