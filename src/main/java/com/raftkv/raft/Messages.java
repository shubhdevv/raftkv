package com.raftkv.raft;

import com.raftkv.json.Json;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The three Raft RPCs (Figure 2 of the Raft paper) and their wire encoding. */
public final class Messages {
    private Messages() {}

    public record RequestVote(long term, String candidateId, long lastLogIndex, long lastLogTerm) {
        public Map<String, Object> toMap() {
            return map("term", term, "candidateId", candidateId, "lastLogIndex", lastLogIndex, "lastLogTerm", lastLogTerm);
        }

        public static RequestVote fromMap(Map<String, Object> m) {
            return new RequestVote(Json.getLong(m, "term"), Json.getString(m, "candidateId"), Json.getLong(m, "lastLogIndex"), Json.getLong(m, "lastLogTerm"));
        }
    }

    public record VoteReply(long term, boolean voteGranted) {
        public Map<String, Object> toMap() {
            return map("term", term, "voteGranted", voteGranted);
        }

        public static VoteReply fromMap(Map<String, Object> m) {
            return new VoteReply(Json.getLong(m, "term"), Json.getBool(m, "voteGranted"));
        }
    }

    /** Doubles as the heartbeat when {@code entries} is empty. */
    public record AppendEntries(long term, String leaderId, long prevLogIndex, long prevLogTerm, List<LogEntry> entries, long leaderCommit) {
        public Map<String, Object> toMap() {
            List<Object> es = new ArrayList<>(entries.size());
            for (LogEntry e : entries) es.add(e.toMap());
            return map("term", term, "leaderId", leaderId, "prevLogIndex", prevLogIndex, "prevLogTerm", prevLogTerm, "entries", es, "leaderCommit", leaderCommit);
        }

        @SuppressWarnings("unchecked")
        public static AppendEntries fromMap(Map<String, Object> m) {
            List<LogEntry> es = new ArrayList<>();
            for (Object o : (List<Object>) m.get("entries")) es.add(LogEntry.fromMap(o));
            return new AppendEntries(Json.getLong(m, "term"), Json.getString(m, "leaderId"), Json.getLong(m, "prevLogIndex"), Json.getLong(m, "prevLogTerm"), es, Json.getLong(m, "leaderCommit"));
        }
    }

    /**
     * On rejection, (conflictTerm, conflictIndex) let the leader skip back a whole
     * term at a time instead of one entry per round trip (the "fast backup"
     * optimization from section 5.3 of the paper).
     */
    public record AppendReply(long term, boolean success, long matchIndex, long conflictTerm, long conflictIndex) {
        public Map<String, Object> toMap() {
            return map("term", term, "success", success, "matchIndex", matchIndex, "conflictTerm", conflictTerm, "conflictIndex", conflictIndex);
        }

        public static AppendReply fromMap(Map<String, Object> m) {
            return new AppendReply(Json.getLong(m, "term"), Json.getBool(m, "success"), Json.getLong(m, "matchIndex"), Json.getLong(m, "conflictTerm"), Json.getLong(m, "conflictIndex"));
        }
    }

    public record InstallSnapshot(long term, String leaderId, long lastIncludedIndex, long lastIncludedTerm, byte[] data) {
        public Map<String, Object> toMap() {
            return map("term", term, "leaderId", leaderId, "lastIncludedIndex", lastIncludedIndex, "lastIncludedTerm", lastIncludedTerm, "data", Base64.getEncoder().encodeToString(data));
        }

        public static InstallSnapshot fromMap(Map<String, Object> m) {
            return new InstallSnapshot(Json.getLong(m, "term"), Json.getString(m, "leaderId"), Json.getLong(m, "lastIncludedIndex"), Json.getLong(m, "lastIncludedTerm"), Base64.getDecoder().decode(Json.getString(m, "data")));
        }
    }

    public record SnapshotReply(long term) {
        public Map<String, Object> toMap() {
            return map("term", term);
        }

        public static SnapshotReply fromMap(Map<String, Object> m) {
            return new SnapshotReply(Json.getLong(m, "term"));
        }
    }

    static Map<String, Object> map(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
        return m;
    }
}
