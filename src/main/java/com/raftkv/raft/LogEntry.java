package com.raftkv.raft;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One entry in the replicated log. {@code command} is opaque to Raft (the state
 * machine interprets it); null marks the no-op a new leader appends to commit
 * entries from earlier terms (Raft paper, section 8).
 */
public record LogEntry(long index, long term, String command) {
    public boolean isNoop() {
        return command == null;
    }

    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("index", index);
        m.put("term", term);
        m.put("command", command);
        return m;
    }

    @SuppressWarnings("unchecked")
    public static LogEntry fromMap(Object o) {
        Map<String, Object> m = (Map<String, Object>) o;
        return new LogEntry(((Number) m.get("index")).longValue(), ((Number) m.get("term")).longValue(), (String) m.get("command"));
    }
}
