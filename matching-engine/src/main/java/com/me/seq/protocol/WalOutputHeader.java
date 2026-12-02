package com.me.seq.protocol;

/** Kafka header；顺序即写入顺序。 */
public record WalOutputHeader(String name, String value) {

    public WalOutputHeader {
        if (name == null || value == null) {
            throw new IllegalArgumentException("header name/value must not be null");
        }
    }
}
