package com.exchange.wal;

/** Thrown when a WAL segment contains corruption that cannot be treated as a torn tail. */
public final class WalCorruptionException extends RuntimeException {

    public WalCorruptionException(String message) {
        super(message);
    }

    public WalCorruptionException(String message, Throwable cause) {
        super(message, cause);
    }
}