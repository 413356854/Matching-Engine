package com.exchange.shadow.reconcile;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/** SHA-256 state hash used for primary/shadow reconciliation. */
public final class StateHasher {

    private StateHasher() {
    }

    public static byte[] sha256(byte[] state) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(state);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    public static String hex(byte[] hash) {
        StringBuilder builder = new StringBuilder(hash.length * 2);
        for (byte value : hash) {
            builder.append(Character.forDigit((value >> 4) & 0x0F, 16));
            builder.append(Character.forDigit(value & 0x0F, 16));
        }
        return builder.toString();
    }
}