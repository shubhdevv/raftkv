package com.raftkv.raft;

import java.util.ArrayList;
import java.util.List;

/**
 * Storage that lives in memory but survives a simulated crash: the simulator
 * "restarts" a node by building a new RaftNode on top of the same instance.
 */
public final class MemoryStorage implements Storage {
    private long term;
    private String votedFor;
    private long snapshotIndex;
    private long snapshotTerm;
    private byte[] snapshot = new byte[0];
    private final List<LogEntry> entries = new ArrayList<>();

    @Override
    public synchronized PersistentState load() {
        return new PersistentState(term, votedFor, snapshotIndex, snapshotTerm, snapshot.clone(), List.copyOf(entries));
    }

    @Override
    public synchronized void saveHardState(long term, String votedFor) {
        this.term = term;
        this.votedFor = votedFor;
    }

    @Override
    public synchronized void append(List<LogEntry> newEntries) {
        entries.addAll(newEntries);
    }

    @Override
    public synchronized void truncateFrom(long index) {
        entries.removeIf(e -> e.index() >= index);
    }

    @Override
    public synchronized void saveSnapshot(long index, long term, byte[] data, List<LogEntry> remaining) {
        snapshotIndex = index;
        snapshotTerm = term;
        snapshot = data.clone();
        entries.clear();
        entries.addAll(remaining);
    }
}
