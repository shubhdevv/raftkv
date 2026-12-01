package com.raftkv.sim;

import com.raftkv.json.Json;
import com.raftkv.kv.KvStateMachine;
import com.raftkv.raft.FileStorage;
import com.raftkv.raft.LogEntry;
import com.raftkv.raft.NotLeaderException;
import com.raftkv.raft.RaftConfig;
import com.raftkv.raft.RaftNode;
import com.raftkv.raft.Storage;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Fault-injection scenarios. Each one builds a cluster, breaks it in a specific way,
 * and asserts both the expected outcome and Raft's safety invariants. Runnable from
 * the command line ({@code raftkv simulate}) and wrapped by JUnit tests in CI.
 */
public final class Scenarios {
    private Scenarios() {}

    public static Map<String, Supplier<String>> all() {
        Map<String, Supplier<String>> m = new LinkedHashMap<>();
        m.put("json-codec-roundtrip", Scenarios::jsonRoundTrip);
        m.put("elects-exactly-one-stable-leader", Scenarios::electsOneLeader);
        m.put("replicates-and-converges", Scenarios::replicates);
        m.put("survives-leader-crash", Scenarios::leaderCrash);
        m.put("minority-partition-cannot-commit-or-read", Scenarios::minorityPartition);
        m.put("lagging-follower-catches-up-via-snapshot", Scenarios::snapshotCatchUp);
        m.put("exactly-once-on-client-retry", Scenarios::exactlyOnce);
        m.put("full-cluster-restart-from-disk", Scenarios::restartFromDisk);
        m.put("torn-write-recovery", Scenarios::tornWriteRecovery);
        m.put("chaos-crashes-partitions-drops", () -> chaos(15_000, 42));
        return m;
    }

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError(msg);
    }

    // ------------------------------------------------------------------ scenarios

    static String jsonRoundTrip() {
        String src = "{\"a\":[1,-2.5,true,null,\"q\\\"\\n\\u00e9\"],\"b\":{}}";
        Object parsed = Json.parse(src);
        check(Json.write(parsed).equals("{\"a\":[1,-2.5,true,null,\"q\\\"\\né\"],\"b\":{}}"), "round trip: " + Json.write(parsed));
        for (String bad : List.of("{", "[1,]", "{\"a\" 1}", "tru", "\"\\x\"", "1 2", "[" .repeat(600) + "]".repeat(600))) {
            try {
                Json.parse(bad);
                throw new AssertionError("accepted invalid JSON: " + bad.substring(0, Math.min(20, bad.length())));
            } catch (Json.JsonException expected) {
                // good
            }
        }
        return "valid documents round-trip; 7 malformed inputs rejected (incl. deep nesting)";
    }

    static String electsOneLeader() {
        try (SimCluster c = new SimCluster(5, RaftConfig.fast())) {
            RaftNode leader = c.awaitLeader(3000);
            long term = leader.term();
            SimCluster.sleep(1500); // healthy network: heartbeats must keep the leader in place
            RaftNode after = c.awaitLeader(1000);
            check(after.id().equals(leader.id()) && after.term() == term, "leadership changed on a healthy network");
            long leaders = c.ids().stream().filter(id -> c.node(id).role() == RaftNode.Role.LEADER).count();
            check(leaders == 1, "expected 1 leader, found " + leaders);
            c.invariants.assertSafe();
            return "leader " + leader.id() + " in term " + term + ", stable for 1.5s";
        }
    }

    static String replicates() {
        try (SimCluster c = new SimCluster(3, RaftConfig.fast())) {
            c.awaitLeader(3000);
            long t = System.nanoTime();
            for (int i = 0; i < 200; i++) c.put("key-" + i, "value-" + i, 3000);
            long ms = (System.nanoTime() - t) / 1_000_000;
            c.awaitConvergence(3000);
            for (String id : c.ids()) check(c.machine(id).size() == 200, id + " has " + c.machine(id).size() + " keys");
            check("value-123".equals(c.get("key-123", 2000).value()), "linearizable read returned wrong value");
            c.invariants.assertSafe();
            return "200 writes committed in " + ms + "ms; 3/3 replicas identical";
        }
    }

    static String leaderCrash() {
        try (SimCluster c = new SimCluster(5, RaftConfig.fast())) {
            RaftNode first = c.awaitLeader(3000);
            for (int i = 0; i < 50; i++) c.put("before-" + i, "v" + i, 3000);
            c.crash(first.id());
            long t = System.nanoTime();
            RaftNode second = c.awaitLeader(5000);
            long failoverMs = (System.nanoTime() - t) / 1_000_000;
            check(!second.id().equals(first.id()) && second.term() > first.term(), "new leader must be different with a higher term");
            for (int i = 0; i < 50; i++) c.put("after-" + i, "v" + i, 3000);
            for (int i = 0; i < 50; i++) check(c.get("before-" + i, 2000) != null, "committed write before-" + i + " lost after failover");
            c.restart(first.id());
            c.awaitConvergence(5000);
            check(c.machine(first.id()).size() == 100, "restarted node did not catch up");
            c.invariants.assertSafe();
            return "failover " + first.id() + " -> " + second.id() + " in " + failoverMs + "ms; no committed write lost; old leader caught up";
        }
    }

    static String minorityPartition() {
        try (SimCluster c = new SimCluster(5, RaftConfig.fast())) {
            RaftNode old = c.awaitLeader(3000);
            c.put("x", "1", 3000);
            List<String> others = c.ids().stream().filter(id -> !id.equals(old.id())).toList();
            Set<String> minority = Set.of(old.id(), others.get(0));
            Set<String> majority = new HashSet<>(others.subList(1, others.size()));
            c.network.partition(minority, majority);

            // The isolated leader accepts a write into its log, but can never commit it.
            var doomed = old.propose(KvStateMachine.put("x", "minority-write", "rogue", 1));
            var staleRead = old.read(sm -> ((KvStateMachine) sm).get("x"));

            RaftNode fresh = awaitLeaderIn(c, majority, 5000);
            check(fresh.term() > old.term(), "majority should elect a leader in a higher term");
            c.put("x", "2", 3000);

            try {
                doomed.get(3000, TimeUnit.MILLISECONDS);
                throw new AssertionError("minority leader committed a write");
            } catch (ExecutionException e) {
                check(e.getCause() instanceof NotLeaderException, "expected NotLeader, got " + e.getCause());
            } catch (TimeoutException | InterruptedException e) {
                throw new AssertionError("minority write neither failed nor committed", e);
            }
            check(staleRead.isCompletedExceptionally(), "deposed leader served a read (would be stale)");
            check(old.role() != RaftNode.Role.LEADER, "CheckQuorum should have deposed the isolated leader");

            c.network.heal();
            c.awaitConvergence(5000);
            for (String id : c.ids()) check("2".equals(c.machine(id).get("x").value()), id + " has wrong value after heal");
            c.invariants.assertSafe();
            return "isolated leader stepped down; its write never committed; stale read refused; majority leader " + fresh.id() + " served writes";
        }
    }

    private static RaftNode awaitLeaderIn(SimCluster c, Set<String> group, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (String id : group) if (c.node(id).role() == RaftNode.Role.LEADER) return c.node(id);
            SimCluster.sleep(10);
        }
        throw new AssertionError("majority did not elect a leader");
    }

    static String snapshotCatchUp() {
        try (SimCluster c = new SimCluster(3, RaftConfig.fast().withSnapshotThreshold(50))) {
            RaftNode leader = c.awaitLeader(3000);
            String lagger = c.ids().stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
            c.crash(lagger);
            for (int i = 0; i < 300; i++) c.put("k" + (i % 40), "v" + i, 3000);
            check(c.leader().snapshotIndex() > 0, "leader should have compacted its log");
            c.restart(lagger);
            c.awaitConvergence(5000);
            check(c.node(lagger).snapshotIndex() > 0, "lagger should have installed a snapshot");
            check(c.machine(lagger).fingerprint().equals(c.machine(leader.id()).fingerprint()), "state differs after snapshot install");
            c.invariants.assertSafe();
            return "leader compacted log to index " + c.leader().snapshotIndex() + "; restarted follower restored via InstallSnapshot";
        }
    }

    static String exactlyOnce() {
        try (SimCluster c = new SimCluster(3, RaftConfig.fast())) {
            c.awaitLeader(3000);
            String cmd = KvStateMachine.put("balance", "100", "atm-7", 1);
            @SuppressWarnings("unchecked") Map<String, Object> first = (Map<String, Object>) c.submit(cmd, 3000);
            // Same request retried (e.g. the reply was lost): must not apply twice.
            @SuppressWarnings("unchecked") Map<String, Object> retry = (Map<String, Object>) c.submit(cmd, 3000);
            check(Boolean.TRUE.equals(retry.get("duplicate")), "retry should be detected as duplicate");
            check(first.get("revision").equals(retry.get("revision")), "retry must return the original result");
            KvStateMachine.Versioned v = c.get("balance", 2000);
            check(v.modRevision() == ((Number) first.get("revision")).longValue(), "value was rewritten by the retry");
            c.invariants.assertSafe();
            return "retried request returned the cached result; applied exactly once (revision " + first.get("revision") + ")";
        }
    }

    static String restartFromDisk() {
        Path dir = tempDir();
        try {
            Map<String, String> expected = new LinkedHashMap<>();
            try (SimCluster c = new SimCluster(3, RaftConfig.fast().withSnapshotThreshold(40), id -> new FileStorage(dir.resolve(id)))) {
                c.awaitLeader(3000);
                for (int i = 0; i < 100; i++) {
                    c.put("disk-" + (i % 30), "v" + i, 3000);
                    expected.put("disk-" + (i % 30), "v" + i);
                }
            } // every node "crashes" at once: only what's on disk survives
            try (SimCluster c = new SimCluster(3, RaftConfig.fast(), id -> new FileStorage(dir.resolve(id)))) {
                c.awaitLeader(3000);
                c.put("after-restart", "yes", 3000);
                for (Map.Entry<String, String> e : expected.entrySet()) {
                    KvStateMachine.Versioned v = c.get(e.getKey(), 2000);
                    check(v != null && e.getValue().equals(v.value()), "lost " + e.getKey() + " across restart");
                }
                c.awaitConvergence(5000);
                c.invariants.assertSafe();
            }
            return "all 3 nodes killed and restarted from disk (snapshot + CRC-checked log); 30/30 keys intact";
        } finally {
            deleteRecursively(dir);
        }
    }

    static String tornWriteRecovery() {
        Path dir = tempDir();
        try {
            FileStorage s = new FileStorage(dir);
            s.load();
            s.saveHardState(3, "n2");
            List<LogEntry> entries = new ArrayList<>();
            for (int i = 1; i <= 5; i++) entries.add(new LogEntry(i, 3, "{\"op\":\"put\",\"key\":\"k" + i + "\",\"value\":\"v\"}"));
            s.append(entries);
            s.close();
            // Simulate a crash in the middle of writing the next record: a header and half a payload.
            Files.write(dir.resolve("log.dat"), new byte[] {0, 0, 0, 40, 1, 2, 3, 4, '{', '"', 'i'}, StandardOpenOption.APPEND);

            FileStorage reopened = new FileStorage(dir);
            Storage.PersistentState st = reopened.load();
            check(st.term() == 3 && "n2".equals(st.votedFor()), "hard state lost");
            check(st.entries().size() == 5, "expected 5 intact entries, got " + st.entries().size());
            check(reopened.recoveredTornRecords() == 1, "torn record not detected");
            reopened.append(List.of(new LogEntry(6, 4, null))); // and the log is writable again
            reopened.close();
            check(new FileStorage(dir).load().entries().size() == 6, "append after recovery failed");
            return "torn tail detected by length/CRC check and truncated; 5 good entries kept; log writable";
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            deleteRecursively(dir);
        }
    }

    /**
     * Randomized chaos: for {@code durationMs}, keep crashing/restarting nodes,
     * partitioning and healing the network, and dropping 10% of messages, while a client
     * keeps writing. Afterwards: every acknowledged write must be present (durability),
     * all replicas must be identical, and no safety invariant may have been violated.
     */
    public static String chaos(long durationMs, long seed) {
        Random rnd = new Random(seed);
        try (SimCluster c = new SimCluster(5, RaftConfig.fast().withSnapshotThreshold(100))) {
            c.awaitLeader(3000);
            c.network.setDropRate(0.10);
            c.network.setDelay(1, 15);
            Map<String, String> acknowledged = new LinkedHashMap<>();
            int faults = 0;
            long end = System.currentTimeMillis() + durationMs;
            long nextFault = System.currentTimeMillis();
            int writes = 0;
            int failedWrites = 0;
            while (System.currentTimeMillis() < end) {
                if (System.currentTimeMillis() >= nextFault) {
                    faults++;
                    injectFault(c, rnd);
                    nextFault = System.currentTimeMillis() + 200 + rnd.nextInt(400);
                }
                String key = "k" + rnd.nextInt(50);
                String value = "w" + writes++;
                try {
                    c.put(key, value, 1500);
                    acknowledged.put(key, value); // only record writes the system confirmed
                } catch (AssertionError timedOut) {
                    failedWrites++; // allowed: no majority available right now (outcome unknown)
                    acknowledged.remove(key); // a timed-out write may or may not have applied
                }
            }
            // Recovery: heal everything and verify.
            c.network.heal();
            c.network.setDropRate(0);
            for (String id : c.ids()) c.restart(id);
            c.awaitLeader(5000);
            c.put("final", "done", 5000);
            c.awaitConvergence(10_000);
            int checked = 0;
            for (Map.Entry<String, String> e : acknowledged.entrySet()) {
                KvStateMachine.Versioned v = c.get(e.getKey(), 3000);
                check(v != null && e.getValue().equals(v.value()), "acknowledged write lost: " + e.getKey() + "=" + e.getValue() + " but found " + (v == null ? null : v.value()));
                checked++;
            }
            c.invariants.assertSafe();
            return String.format("%d faults injected over %.0fs, %d writes acked (%d timed out during outages), %d elections, %d msgs dropped; %d final values verified; 0 safety violations",
                    faults, durationMs / 1000.0, writes - failedWrites, failedWrites, c.invariants.elections(), c.network.dropped(), checked);
        }
    }

    private static void injectFault(SimCluster c, Random rnd) {
        List<String> ids = c.ids();
        List<String> down = ids.stream().filter(id -> !c.isUp(id)).toList();
        switch (rnd.nextInt(6)) {
            case 0, 1 -> { // crash a node, keeping a majority alive so progress is possible
                if (down.size() < 2) {
                    List<String> up = ids.stream().filter(c::isUp).toList();
                    RaftNode l = c.leader();
                    String victim = rnd.nextBoolean() && l != null ? l.id() : up.get(rnd.nextInt(up.size()));
                    c.crash(victim);
                }
            }
            case 2 -> {
                if (!down.isEmpty()) c.restart(down.get(rnd.nextInt(down.size())));
            }
            case 3 -> { // random 2/3 or 1/4 split
                List<String> shuffled = new ArrayList<>(ids);
                java.util.Collections.shuffle(shuffled, rnd);
                int cut = 1 + rnd.nextInt(2);
                c.network.partition(new HashSet<>(shuffled.subList(0, cut)), new HashSet<>(shuffled.subList(cut, shuffled.size())));
            }
            default -> c.network.heal();
        }
    }

    // ------------------------------------------------------------------ helpers

    private static Path tempDir() {
        try {
            return Files.createTempDirectory("raftkv-test-");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void deleteRecursively(Path dir) {
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        } catch (IOException ignored) {
            // best-effort cleanup of a temp dir
        }
    }
}
