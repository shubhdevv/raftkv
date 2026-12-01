package com.raftkv.sim;

import com.raftkv.kv.KvStateMachine;
import com.raftkv.raft.MemoryStorage;
import com.raftkv.raft.NotLeaderException;
import com.raftkv.raft.RaftConfig;
import com.raftkv.raft.RaftNode;
import com.raftkv.raft.Storage;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/** A whole Raft cluster in one JVM, with crash/restart/partition controls and a retrying client. */
public final class SimCluster implements AutoCloseable {
    public final SimNetwork network;
    public final Invariants invariants = new Invariants();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4);
    private final ScheduledExecutorService netExecutor = Executors.newScheduledThreadPool(4);
    private final RaftConfig config;
    private final List<String> ids = new ArrayList<>();
    private final Map<String, Storage> storages = new LinkedHashMap<>();
    private final Map<String, RaftNode> nodes = new LinkedHashMap<>();
    private final Map<String, KvStateMachine> machines = new LinkedHashMap<>();
    private final String clientId = "client-" + UUID.randomUUID().toString().substring(0, 8);
    private long requestSeq;

    public SimCluster(int size, RaftConfig config) {
        this(size, config, id -> new MemoryStorage());
    }

    public SimCluster(int size, RaftConfig config, Function<String, Storage> storageFactory) {
        this.config = config;
        this.network = new SimNetwork(netExecutor);
        for (int i = 1; i <= size; i++) ids.add("n" + i);
        for (String id : ids) storages.put(id, storageFactory.apply(id));
        for (String id : ids) boot(id);
    }

    private void boot(String id) {
        List<String> peers = ids.stream().filter(p -> !p.equals(id)).toList();
        KvStateMachine sm = new KvStateMachine();
        RaftNode node = new RaftNode(id, peers, network.transportFor(id), storages.get(id), sm, config, scheduler, invariants);
        nodes.put(id, node);
        machines.put(id, sm);
        network.register(id, node);
        network.setDown(id, false);
        node.start();
    }

    public List<String> ids() {
        return List.copyOf(ids);
    }

    public RaftNode node(String id) {
        return nodes.get(id);
    }

    public KvStateMachine machine(String id) {
        return machines.get(id);
    }

    /** Simulates a process crash: the node stops; only what it persisted survives. */
    public void crash(String id) {
        network.setDown(id, true);
        nodes.get(id).stop();
    }

    /** Restarts a crashed node from its persisted storage, with a fresh (empty) state machine. */
    public void restart(String id) {
        if (nodes.get(id).isRunning()) return;
        boot(id);
    }

    public boolean isUp(String id) {
        return nodes.get(id).isRunning();
    }

    /** The running leader with the highest term, if any. */
    public RaftNode leader() {
        RaftNode best = null;
        for (RaftNode n : nodes.values()) {
            if (n.isRunning() && n.role() == RaftNode.Role.LEADER && (best == null || n.term() > best.term())) best = n;
        }
        return best;
    }

    public RaftNode awaitLeader(long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            RaftNode l = leader();
            if (l != null) return l;
            sleep(10);
        }
        throw new AssertionError("no leader elected within " + timeoutMs + "ms");
    }

    // ------------------------------------------------------------- client ops

    /**
     * Writes through whichever node is leader, retrying on leader changes and timeouts.
     * The same (clientId, requestId) is reused across retries, so a write is applied
     * exactly once even if an earlier attempt committed before its reply was lost.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> put(String key, String value, long timeoutMs) {
        long req = ++requestSeq;
        return (Map<String, Object>) submit(KvStateMachine.put(key, value, clientId, req), timeoutMs);
    }

    public Object submit(String command, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        Exception last = null;
        while (System.currentTimeMillis() < deadline) {
            RaftNode l = leader();
            if (l == null) {
                sleep(10);
                continue;
            }
            try {
                return l.propose(command).get(Math.min(1000, Math.max(1, deadline - System.currentTimeMillis())), TimeUnit.MILLISECONDS);
            } catch (ExecutionException e) {
                last = e;
                if (!(e.getCause() instanceof NotLeaderException)) throw new AssertionError("unexpected failure", e.getCause());
                sleep(10);
            } catch (TimeoutException e) {
                last = e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("write not committed within " + timeoutMs + "ms", last);
    }

    /** Linearizable read through the leader (ReadIndex), retrying on leader changes. */
    public KvStateMachine.Versioned get(String key, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            RaftNode l = leader();
            if (l != null) {
                try {
                    return l.<KvStateMachine.Versioned>read(sm -> ((KvStateMachine) sm).get(key)).get(1000, TimeUnit.MILLISECONDS);
                } catch (ExecutionException | TimeoutException e) {
                    // leader changed or lost quorum: retry
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }
            sleep(10);
        }
        throw new AssertionError("read did not complete within " + timeoutMs + "ms");
    }

    /** Waits until every running node has applied the leader's commit index and states match. */
    public void awaitConvergence(long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        String detail = "";
        while (System.currentTimeMillis() < deadline) {
            RaftNode l = leader();
            if (l != null) {
                long commit = l.commitIndex();
                boolean ok = true;
                String fp = null;
                StringBuilder sb = new StringBuilder();
                for (String id : ids) {
                    RaftNode n = nodes.get(id);
                    if (!n.isRunning()) continue;
                    sb.append(id).append(":applied=").append(n.lastApplied()).append(' ');
                    if (n.lastApplied() < commit) ok = false;
                    String f = machines.get(id).fingerprint();
                    if (fp == null) fp = f;
                    else if (n.lastApplied() == l.lastApplied() && !fp.equals(f)) ok = false;
                }
                detail = "commit=" + commit + " " + sb;
                if (ok && allFingerprintsEqual()) return;
            }
            sleep(20);
        }
        throw new AssertionError("cluster did not converge within " + timeoutMs + "ms: " + detail);
    }

    private boolean allFingerprintsEqual() {
        String fp = null;
        long applied = -1;
        for (String id : ids) {
            RaftNode n = nodes.get(id);
            if (!n.isRunning()) continue;
            if (applied == -1) applied = n.lastApplied();
            if (n.lastApplied() != applied) return false;
            String f = machines.get(id).fingerprint();
            if (fp == null) fp = f;
            else if (!fp.equals(f)) return false;
        }
        return true;
    }

    public static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        nodes.values().forEach(RaftNode::stop);
        scheduler.shutdownNow();
        netExecutor.shutdownNow();
    }
}
