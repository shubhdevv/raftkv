package com.raftkv.raft;

/**
 * Timing and sizing knobs. The election timeout must be much larger than the
 * heartbeat interval (and than typical network latency) or followers will start
 * needless elections; randomizing it within a range makes split votes rare.
 */
public record RaftConfig(long electionTimeoutMinMs, long electionTimeoutMaxMs, long heartbeatMs, int maxEntriesPerAppend, int snapshotThreshold, long tickMs) {

    public static RaftConfig defaults() {
        return new RaftConfig(300, 600, 75, 256, 2_000, 10);
    }

    /** Faster timings for in-process simulation. */
    public static RaftConfig fast() {
        return new RaftConfig(150, 300, 40, 64, 200, 5);
    }

    public RaftConfig withSnapshotThreshold(int threshold) {
        return new RaftConfig(electionTimeoutMinMs, electionTimeoutMaxMs, heartbeatMs, maxEntriesPerAppend, threshold, tickMs);
    }
}
