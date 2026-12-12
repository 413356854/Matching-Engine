package com.exchange.shadow.reconcile;

/** Compares primary and shadow state snapshots by SHA-256 state hash. */
public final class Reconciler {

    private Reconciler() {
    }

    public record Result(boolean match, String primaryHash, String shadowHash) {
    }

    public static Result compare(byte[] primaryState, byte[] shadowState) {
        String primaryHash = StateHasher.hex(StateHasher.sha256(primaryState));
        String shadowHash = StateHasher.hex(StateHasher.sha256(shadowState));
        return new Result(primaryHash.equals(shadowHash), primaryHash, shadowHash);
    }
}