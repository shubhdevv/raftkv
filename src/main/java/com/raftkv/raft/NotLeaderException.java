package com.raftkv.raft;

/** Thrown when a request reaches a node that isn't (or stopped being) the leader. */
public class NotLeaderException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final String leaderHint;

    public NotLeaderException(String leaderHint, String message) {
        super(message);
        this.leaderHint = leaderHint;
    }

    /** The id of the node believed to be leader, or null if unknown (e.g. mid-election). */
    public String leaderHint() {
        return leaderHint;
    }
}
