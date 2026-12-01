package com.raftkv.kv;

import com.raftkv.json.Json;
import com.raftkv.raft.LogEntry;
import com.raftkv.raft.StateMachine;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/**
 * The replicated application: an ordered key-value map with per-key revisions
 * (like etcd's mod_revision), compare-and-swap, and client sessions for
 * exactly-once semantics.
 *
 * Commands (JSON): {"op":"put|delete|cas", "key", "value", "expected", "clientId", "requestId"}
 */
public final class KvStateMachine implements StateMachine {

    public record Versioned(String value, long createRevision, long modRevision) {}

    private record Session(long lastRequestId, Map<String, Object> lastResult) {}

    private final NavigableMap<String, Versioned> data = new TreeMap<>();
    private final Map<String, Session> sessions = new HashMap<>();
    private long appliedIndex;

    @Override
    public Object apply(LogEntry entry) {
        appliedIndex = entry.index();
        Map<String, Object> cmd = Json.parseObject(entry.command());
        String clientId = Json.getString(cmd, "clientId");
        long requestId = cmd.get("requestId") instanceof Number n ? n.longValue() : 0;

        // Exactly-once: if a client retried a request that was already applied (e.g. the
        // leader crashed after committing but before replying), return the saved result.
        if (clientId != null) {
            Session s = sessions.get(clientId);
            if (s != null && requestId <= s.lastRequestId()) {
                Map<String, Object> dup = new LinkedHashMap<>(s.lastResult());
                dup.put("duplicate", true);
                return dup;
            }
        }

        Map<String, Object> result = execute(cmd, entry.index());
        if (clientId != null) sessions.put(clientId, new Session(requestId, result));
        return result;
    }

    private Map<String, Object> execute(Map<String, Object> cmd, long revision) {
        String op = Json.getString(cmd, "op");
        String key = Json.getString(cmd, "key");
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("revision", revision);
        switch (op) {
            case "put" -> {
                Versioned prev = data.get(key);
                data.put(key, new Versioned(Json.getString(cmd, "value"), prev == null ? revision : prev.createRevision(), revision));
                r.put("ok", true);
                r.put("previous", prev == null ? null : prev.value());
            }
            case "delete" -> {
                Versioned prev = data.remove(key);
                r.put("ok", true);
                r.put("deleted", prev != null);
            }
            case "cas" -> {
                // Atomic compare-and-swap: the building block for locks and leader election
                // on top of the store. "expected": null means "only if the key doesn't exist".
                Versioned cur = data.get(key);
                String expected = Json.getString(cmd, "expected");
                boolean match = cur == null ? expected == null : cur.value().equals(expected);
                if (match) data.put(key, new Versioned(Json.getString(cmd, "value"), cur == null ? revision : cur.createRevision(), revision));
                r.put("ok", match);
                r.put("current", match ? Json.getString(cmd, "value") : (cur == null ? null : cur.value()));
            }
            default -> {
                r.put("ok", false);
                r.put("error", "unknown op: " + op);
            }
        }
        return r;
    }

    // ------------------------------------------------------------------ reads

    public Versioned get(String key) {
        return data.get(key);
    }

    public List<Map<String, Object>> list(String prefix, int limit) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, Versioned> e : data.tailMap(prefix, true).entrySet()) {
            if (!e.getKey().startsWith(prefix) || out.size() >= limit) break;
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("key", e.getKey());
            m.put("value", e.getValue().value());
            m.put("modRevision", e.getValue().modRevision());
            out.add(m);
        }
        return out;
    }

    public int size() {
        return data.size();
    }

    public long appliedIndex() {
        return appliedIndex;
    }

    /** Deterministic fingerprint of the full state: equal on all replicas at the same index. */
    public String fingerprint() {
        return Integer.toHexString(Json.write(snapshotMap()).hashCode());
    }

    // -------------------------------------------------------------- snapshots

    private Map<String, Object> snapshotMap() {
        Map<String, Object> d = new LinkedHashMap<>();
        for (Map.Entry<String, Versioned> e : data.entrySet()) {
            d.put(e.getKey(), List.of(e.getValue().value(), e.getValue().createRevision(), e.getValue().modRevision()));
        }
        Map<String, Object> s = new TreeMap<>();
        for (Map.Entry<String, Session> e : sessions.entrySet()) {
            Map<String, Object> sm = new LinkedHashMap<>();
            sm.put("requestId", e.getValue().lastRequestId());
            sm.put("result", e.getValue().lastResult());
            s.put(e.getKey(), sm);
        }
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("appliedIndex", appliedIndex);
        m.put("data", d);
        m.put("sessions", s);
        return m;
    }

    @Override
    public byte[] snapshot() {
        return Json.write(snapshotMap()).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void restore(byte[] snapshot) {
        data.clear();
        sessions.clear();
        if (snapshot.length == 0) return;
        Map<String, Object> m = Json.parseObject(new String(snapshot, StandardCharsets.UTF_8));
        appliedIndex = Json.getLong(m, "appliedIndex");
        for (Map.Entry<String, Object> e : ((Map<String, Object>) m.get("data")).entrySet()) {
            List<Object> v = (List<Object>) e.getValue();
            data.put(e.getKey(), new Versioned((String) v.get(0), ((Number) v.get(1)).longValue(), ((Number) v.get(2)).longValue()));
        }
        for (Map.Entry<String, Object> e : ((Map<String, Object>) m.get("sessions")).entrySet()) {
            Map<String, Object> sm = (Map<String, Object>) e.getValue();
            sessions.put(e.getKey(), new Session(Json.getLong(sm, "requestId"), (Map<String, Object>) sm.get("result")));
        }
    }

    // --------------------------------------------------------- command builders

    public static String put(String key, String value, String clientId, long requestId) {
        return command("put", key, value, null, clientId, requestId);
    }

    public static String delete(String key, String clientId, long requestId) {
        return command("delete", key, null, null, clientId, requestId);
    }

    public static String cas(String key, String expected, String value, String clientId, long requestId) {
        return command("cas", key, value, expected, clientId, requestId);
    }

    private static String command(String op, String key, String value, String expected, String clientId, long requestId) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("op", op);
        m.put("key", key);
        if (value != null) m.put("value", value);
        if (op.equals("cas")) m.put("expected", expected);
        if (clientId != null) {
            m.put("clientId", clientId);
            m.put("requestId", requestId);
        }
        return Json.write(m);
    }
}
