package com.raftkv.raft;

import java.util.ArrayList;
import java.util.List;

/**
 * In-memory view of the log after the latest snapshot. Indexes are global (1-based);
 * entries up to {@code snapshotIndex} have been compacted away and only their last
 * index/term is remembered, which is all the consistency check needs.
 */
final class RaftLog {
    private final List<LogEntry> entries = new ArrayList<>();
    private long snapshotIndex;
    private long snapshotTerm;

    RaftLog(long snapshotIndex, long snapshotTerm, List<LogEntry> entries) {
        this.snapshotIndex = snapshotIndex;
        this.snapshotTerm = snapshotTerm;
        for (LogEntry e : entries) if (e.index() > snapshotIndex) this.entries.add(e);
    }

    long snapshotIndex() {
        return snapshotIndex;
    }

    long snapshotTerm() {
        return snapshotTerm;
    }

    long lastIndex() {
        return entries.isEmpty() ? snapshotIndex : entries.get(entries.size() - 1).index();
    }

    long lastTerm() {
        return entries.isEmpty() ? snapshotTerm : entries.get(entries.size() - 1).term();
    }

    int size() {
        return entries.size();
    }

    /** Term of the entry at {@code index}, or -1 if it isn't in the log (compacted or beyond the end). */
    long term(long index) {
        if (index == snapshotIndex) return snapshotTerm;
        if (index < snapshotIndex || index > lastIndex()) return -1;
        return entries.get((int) (index - snapshotIndex - 1)).term();
    }

    LogEntry get(long index) {
        if (index <= snapshotIndex || index > lastIndex()) throw new IndexOutOfBoundsException("log index " + index);
        return entries.get((int) (index - snapshotIndex - 1));
    }

    List<LogEntry> from(long index, int max) {
        if (index <= snapshotIndex) throw new IndexOutOfBoundsException("compacted: " + index);
        int start = (int) (index - snapshotIndex - 1);
        if (start >= entries.size()) return List.of();
        return List.copyOf(entries.subList(start, Math.min(entries.size(), start + max)));
    }

    List<LogEntry> all() {
        return List.copyOf(entries);
    }

    void append(LogEntry e) {
        if (e.index() != lastIndex() + 1) throw new IllegalStateException("non-contiguous append " + e.index() + " after " + lastIndex());
        entries.add(e);
    }

    void truncateFrom(long index) {
        while (!entries.isEmpty() && lastIndex() >= index) entries.remove(entries.size() - 1);
    }

    /** First index in the log whose term equals {@code term} (used for fast backup). */
    long firstIndexOfTerm(long term) {
        for (LogEntry e : entries) if (e.term() == term) return e.index();
        return snapshotIndex + 1;
    }

    /** Last index whose term equals {@code term}, or -1. */
    long lastIndexOfTerm(long term) {
        for (int i = entries.size() - 1; i >= 0; i--) if (entries.get(i).term() == term) return entries.get(i).index();
        return -1;
    }

    /** Drops entries up to and including {@code index} after a snapshot. */
    void compactTo(long index, long term) {
        entries.removeIf(e -> e.index() <= index);
        snapshotIndex = index;
        snapshotTerm = term;
    }

    /** Replaces the whole log with a snapshot from the leader. */
    void resetTo(long index, long term) {
        entries.clear();
        snapshotIndex = index;
        snapshotTerm = term;
    }
}
