package com.raftkv.raft;

import java.util.List;

/**
 * Durable state. Raft's safety depends on these writes reaching stable storage
 * <em>before</em> the node replies to an RPC: a node that forgets it voted, or
 * forgets entries it acknowledged, can cause two leaders or lost commits.
 */
public interface Storage {

    record PersistentState(long term, String votedFor, long snapshotIndex, long snapshotTerm, byte[] snapshot, List<LogEntry> entries) {}

    PersistentState load();

    /** Persist currentTerm and votedFor (the "hard state"). */
    void saveHardState(long term, String votedFor);

    void append(List<LogEntry> entries);

    /** Delete all entries with index >= {@code index} (conflict resolution). */
    void truncateFrom(long index);

    /** Store a snapshot and discard every log entry it covers. */
    void saveSnapshot(long index, long term, byte[] data, List<LogEntry> remaining);
}
