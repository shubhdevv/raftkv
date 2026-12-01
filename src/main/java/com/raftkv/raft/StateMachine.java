package com.raftkv.raft;

/**
 * The deterministic application that Raft replicates. Every node applies the same
 * committed commands in the same order, so every node ends up in the same state.
 */
public interface StateMachine {
    /** Applies a committed command and returns its result (null for no-ops). */
    Object apply(LogEntry entry);

    byte[] snapshot();

    void restore(byte[] snapshot);
}
