package com.raftkv.sim;

import com.raftkv.raft.LogEntry;
import com.raftkv.raft.RaftNode;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Watches every node and records violations of Raft's core safety properties
 * (section 5.2 and Figure 3 of the paper):
 *
 * <ul>
 *   <li><b>Election Safety</b>: at most one leader can be elected in a given term.</li>
 *   <li><b>State Machine Safety</b>: if any node applies an entry at an index, no other
 *       node ever applies a different entry at that index.</li>
 * </ul>
 */
public final class Invariants implements RaftNode.Observer {
    private final Map<Long, String> leaderOfTerm = new ConcurrentHashMap<>();
    private final Map<Long, LogEntry> appliedAt = new ConcurrentHashMap<>();
    private final List<String> violations = new CopyOnWriteArrayList<>();
    private final java.util.concurrent.atomic.AtomicLong elections = new java.util.concurrent.atomic.AtomicLong();

    @Override
    public void onLeaderElected(String nodeId, long term) {
        elections.incrementAndGet();
        String prev = leaderOfTerm.putIfAbsent(term, nodeId);
        if (prev != null && !prev.equals(nodeId)) {
            violations.add("ELECTION SAFETY: term " + term + " has two leaders: " + prev + " and " + nodeId);
        }
    }

    @Override
    public void onApplied(String nodeId, LogEntry entry) {
        LogEntry prev = appliedAt.putIfAbsent(entry.index(), entry);
        if (prev != null && (prev.term() != entry.term() || !Objects.equals(prev.command(), entry.command()))) {
            violations.add("STATE MACHINE SAFETY: index " + entry.index() + " applied as " + prev + " elsewhere but " + entry + " on " + nodeId);
        }
    }

    public List<String> violations() {
        return List.copyOf(violations);
    }

    public long elections() {
        return elections.get();
    }

    public int appliedEntries() {
        return appliedAt.size();
    }

    public void assertSafe() {
        if (!violations.isEmpty()) throw new AssertionError(String.join("\n", violations));
    }
}
