package com.raftkv.sim;

import com.raftkv.raft.Messages.AppendEntries;
import com.raftkv.raft.Messages.AppendReply;
import com.raftkv.raft.Messages.InstallSnapshot;
import com.raftkv.raft.Messages.RequestVote;
import com.raftkv.raft.Messages.SnapshotReply;
import com.raftkv.raft.Messages.VoteReply;
import com.raftkv.raft.Transport;
import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * An in-memory network for fault injection. Every message (request and reply) is
 * delivered asynchronously after a random delay, and can be dropped, or blocked by a
 * crash or a partition. That's the same failure model Raft must survive in production,
 * just reproducible in milliseconds inside one JVM.
 */
public final class SimNetwork {
    private final Map<String, Transport.Handler> handlers = new ConcurrentHashMap<>();
    private final Set<String> down = ConcurrentHashMap.newKeySet();
    private volatile Map<String, Integer> groups; // null = fully connected
    private volatile double dropRate;
    private volatile long minDelayMs = 1;
    private volatile long maxDelayMs = 6;
    private final ScheduledExecutorService executor;
    private final java.util.concurrent.atomic.AtomicLong delivered = new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong dropped = new java.util.concurrent.atomic.AtomicLong();

    public SimNetwork(ScheduledExecutorService executor) {
        this.executor = executor;
    }

    public void register(String id, Transport.Handler handler) {
        handlers.put(id, handler);
    }

    public void setDown(String id, boolean isDown) {
        if (isDown) down.add(id);
        else down.remove(id);
    }

    /** Splits the cluster: nodes can only talk to nodes in the same group. */
    @SafeVarargs
    public final void partition(Set<String>... parts) {
        Map<String, Integer> g = new ConcurrentHashMap<>();
        for (int i = 0; i < parts.length; i++) for (String id : parts[i]) g.put(id, i);
        groups = g;
    }

    public void heal() {
        groups = null;
    }

    public void setDropRate(double rate) {
        this.dropRate = rate;
    }

    public void setDelay(long minMs, long maxMs) {
        this.minDelayMs = minMs;
        this.maxDelayMs = maxMs;
    }

    public long delivered() {
        return delivered.get();
    }

    public long dropped() {
        return dropped.get();
    }

    private boolean reachable(String a, String b) {
        if (down.contains(a) || down.contains(b)) return false;
        Map<String, Integer> g = groups;
        return g == null || g.getOrDefault(a, -1).equals(g.getOrDefault(b, -2));
    }

    private boolean lost() {
        return dropRate > 0 && ThreadLocalRandom.current().nextDouble() < dropRate;
    }

    private long delay() {
        return minDelayMs + ThreadLocalRandom.current().nextLong(Math.max(1, maxDelayMs - minDelayMs + 1));
    }

    private <T> CompletableFuture<T> send(String from, String to, Function<Transport.Handler, T> call) {
        CompletableFuture<T> f = new CompletableFuture<>();
        executor.schedule(() -> {
            Transport.Handler h = handlers.get(to);
            if (h == null || !reachable(from, to) || lost()) {
                dropped.incrementAndGet();
                f.completeExceptionally(new IOException(from + " -> " + to + " unreachable"));
                return;
            }
            T reply;
            try {
                reply = call.apply(h);
            } catch (RuntimeException e) {
                f.completeExceptionally(e);
                return;
            }
            // The reply crosses the network too, and can also be lost.
            executor.schedule(() -> {
                if (!reachable(to, from) || lost()) {
                    dropped.incrementAndGet();
                    f.completeExceptionally(new IOException(to + " -> " + from + " reply lost"));
                } else {
                    delivered.incrementAndGet();
                    f.complete(reply);
                }
            }, delay(), TimeUnit.MILLISECONDS);
        }, delay(), TimeUnit.MILLISECONDS);
        return f;
    }

    public Transport transportFor(String from) {
        return new Transport() {
            @Override
            public CompletableFuture<VoteReply> requestVote(String target, RequestVote request) {
                return send(from, target, h -> h.handleRequestVote(request));
            }

            @Override
            public CompletableFuture<AppendReply> appendEntries(String target, AppendEntries request) {
                return send(from, target, h -> h.handleAppendEntries(request));
            }

            @Override
            public CompletableFuture<SnapshotReply> installSnapshot(String target, InstallSnapshot request) {
                return send(from, target, h -> h.handleInstallSnapshot(request));
            }
        };
    }
}
