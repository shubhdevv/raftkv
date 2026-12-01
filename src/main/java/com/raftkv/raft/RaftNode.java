package com.raftkv.raft;

import com.raftkv.raft.Messages.AppendEntries;
import com.raftkv.raft.Messages.AppendReply;
import com.raftkv.raft.Messages.InstallSnapshot;
import com.raftkv.raft.Messages.RequestVote;
import com.raftkv.raft.Messages.SnapshotReply;
import com.raftkv.raft.Messages.VoteReply;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * A Raft consensus node (Ongaro & Ousterhout, "In Search of an Understandable
 * Consensus Algorithm", 2014), following Figure 2 of the paper, plus:
 * <ul>
 *   <li>fast log backtracking via conflict term/index (section 5.3)</li>
 *   <li>a no-op entry on election so earlier-term entries can commit (section 8)</li>
 *   <li>linearizable reads with ReadIndex: no log write, but a quorum heartbeat round (section 6.4 of the thesis)</li>
 *   <li>CheckQuorum: a leader that can't reach a majority steps down instead of lingering</li>
 *   <li>log compaction with snapshots and InstallSnapshot (section 7)</li>
 * </ul>
 *
 * Concurrency: all state is guarded by this object's monitor. RPCs are sent
 * asynchronously; replies re-enter through synchronized callbacks. Durable writes
 * (term, vote, log) happen before any reply leaves the node.
 */
public final class RaftNode implements Transport.Handler {

    public enum Role { FOLLOWER, CANDIDATE, LEADER }

    /** Hooks for tests and the simulator to observe safety-relevant events. */
    public interface Observer {
        default void onLeaderElected(String nodeId, long term) {}

        default void onApplied(String nodeId, LogEntry entry) {}
    }

    private record Pending(long term, CompletableFuture<Object> future) {}

    private static final class ReadRequest {
        final long readIndex;
        final long round;
        final Function<StateMachine, Object> fn;
        final CompletableFuture<Object> future;
        boolean confirmed;

        ReadRequest(long readIndex, long round, Function<StateMachine, Object> fn, CompletableFuture<Object> future) {
            this.readIndex = readIndex;
            this.round = round;
            this.fn = fn;
            this.future = future;
        }
    }

    private final String id;
    private final List<String> peers;
    private final Transport transport;
    private final Storage storage;
    private final StateMachine stateMachine;
    private final RaftConfig config;
    private final ScheduledExecutorService scheduler;
    private final Observer observer;
    private final Random random = new Random();

    // Persistent state (mirrored to Storage before replying to anyone).
    private long currentTerm;
    private String votedFor;
    private RaftLog log;
    private byte[] snapshotData = new byte[0];

    // Volatile state.
    private Role role = Role.FOLLOWER;
    private String leaderId;
    private long commitIndex;
    private long lastApplied;
    private long electionDeadline;
    private final Set<String> votesReceived = new HashSet<>();

    // Leader state, reinitialized on every election.
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private final Map<String, Long> lastContact = new HashMap<>();
    private final Map<String, Long> ackedRound = new HashMap<>();
    private final Map<String, Long> inflightSince = new HashMap<>();
    private final Set<String> resendPending = new HashSet<>();
    private long nextHeartbeatAt;
    private long round;
    private long termStartIndex;
    private final Map<Long, Pending> pending = new HashMap<>();
    private final List<ReadRequest> reads = new ArrayList<>();

    // Group commit: proposals accumulate here and are persisted with ONE fsync per batch.
    private final List<LogEntry> unflushed = new ArrayList<>();
    private long persistedIndex;
    private boolean flushScheduled;

    private ScheduledFuture<?> tickTask;
    private boolean running;

    public RaftNode(String id, List<String> peers, Transport transport, Storage storage, StateMachine stateMachine,
                    RaftConfig config, ScheduledExecutorService scheduler, Observer observer) {
        this.id = id;
        this.peers = List.copyOf(peers);
        this.transport = transport;
        this.storage = storage;
        this.stateMachine = stateMachine;
        this.config = config;
        this.scheduler = scheduler;
        this.observer = observer == null ? new Observer() {} : observer;
    }

    // ================================================================ lifecycle

    public synchronized void start() {
        Storage.PersistentState s = storage.load();
        currentTerm = s.term();
        votedFor = s.votedFor();
        log = new RaftLog(s.snapshotIndex(), s.snapshotTerm(), s.entries());
        if (s.snapshot() != null && s.snapshot().length > 0) {
            stateMachine.restore(s.snapshot());
            snapshotData = s.snapshot();
        }
        // Everything in the snapshot was committed; anything after it is re-learned from the leader.
        commitIndex = lastApplied = s.snapshotIndex();
        persistedIndex = log.lastIndex();
        running = true;
        resetElectionTimer();
        tickTask = scheduler.scheduleAtFixedRate(this::tick, config.tickMs(), config.tickMs(), TimeUnit.MILLISECONDS);
    }

    /** Stops the node (a crash, from the cluster's point of view). Persistent state stays in Storage. */
    public synchronized void stop() {
        flushNow();
        running = false;
        if (tickTask != null) tickTask.cancel(false);
        failPending("node stopped");
    }

    private synchronized void tick() {
        if (!running) return;
        long now = now();
        if (role == Role.LEADER) {
            if (!hasQuorumContact(now)) {
                // CheckQuorum: we may be on the minority side of a partition. Step down so
                // clients stop waiting on us and can find the real leader.
                stepDown(currentTerm);
                return;
            }
            if (now >= nextHeartbeatAt) broadcastAppend();
        } else if (now >= electionDeadline) {
            startElection();
        }
    }

    // ================================================================ elections

    private void resetElectionTimer() {
        long span = config.electionTimeoutMaxMs() - config.electionTimeoutMinMs();
        electionDeadline = now() + config.electionTimeoutMinMs() + (span > 0 ? random.nextLong(span) : 0);
    }

    private void startElection() {
        role = Role.CANDIDATE;
        currentTerm++;
        votedFor = id;
        leaderId = null;
        storage.saveHardState(currentTerm, votedFor);
        resetElectionTimer(); // randomized: if this election splits the vote, someone else times out first next time
        votesReceived.clear();
        votesReceived.add(id);
        if (hasMajority(votesReceived.size())) {
            becomeLeader();
            return;
        }
        RequestVote req = new RequestVote(currentTerm, id, log.lastIndex(), log.lastTerm());
        for (String peer : peers) {
            transport.requestVote(peer, req).whenComplete((reply, err) -> {
                if (err == null) onVoteReply(peer, req, reply);
            });
        }
    }

    private synchronized void onVoteReply(String peer, RequestVote req, VoteReply reply) {
        if (!running) return;
        if (reply.term() > currentTerm) {
            stepDown(reply.term());
            return;
        }
        if (role != Role.CANDIDATE || currentTerm != req.term() || !reply.voteGranted()) return;
        votesReceived.add(peer);
        if (hasMajority(votesReceived.size())) becomeLeader();
    }

    @Override
    public synchronized VoteReply handleRequestVote(RequestVote req) {
        if (!running) throw new IllegalStateException("node " + id + " is not running");
        if (req.term() > currentTerm) stepDown(req.term());
        // Election restriction (5.4.1): only vote for candidates whose log is at least as
        // up-to-date as ours, so a leader always holds every committed entry.
        boolean upToDate = req.lastLogTerm() > log.lastTerm()
                || (req.lastLogTerm() == log.lastTerm() && req.lastLogIndex() >= log.lastIndex());
        boolean grant = req.term() == currentTerm
                && (votedFor == null || votedFor.equals(req.candidateId()))
                && upToDate;
        if (grant) {
            votedFor = req.candidateId();
            storage.saveHardState(currentTerm, votedFor); // durable before the reply leaves
            resetElectionTimer();
        }
        return new VoteReply(currentTerm, grant);
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = id;
        long now = now();
        inflightSince.clear();
        resendPending.clear();
        for (String peer : peers) {
            nextIndex.put(peer, log.lastIndex() + 1);
            matchIndex.put(peer, 0L);
            lastContact.put(peer, now);
            ackedRound.put(peer, 0L);
        }
        // Commit a no-op from our own term: this also commits any earlier-term entries we
        // inherited (Figure 8), and marks the point after which ReadIndex reads are safe.
        LogEntry noop = new LogEntry(log.lastIndex() + 1, currentTerm, null);
        appendLocal(noop);
        termStartIndex = noop.index();
        observer.onLeaderElected(id, currentTerm);
        if (peers.isEmpty()) advanceCommitIndex();
        broadcastAppend();
    }

    /** Reverts to follower; adopts a newer term if we saw one. */
    private void stepDown(long term) {
        flushNow(); // never leave accepted-but-unpersisted entries behind when changing role
        if (term > currentTerm) {
            currentTerm = term;
            votedFor = null;
            storage.saveHardState(currentTerm, votedFor);
        }
        if (role == Role.LEADER) failPending("leadership lost; the request may or may not have been applied");
        if (role != Role.FOLLOWER) leaderId = null;
        role = Role.FOLLOWER;
        resetElectionTimer();
    }

    // ================================================================ replication

    private void broadcastAppend() {
        round++;
        nextHeartbeatAt = now() + config.heartbeatMs();
        for (String peer : peers) replicate(peer);
    }

    /**
     * Flow control: at most one replication RPC in flight per follower. While one is in
     * flight, new entries accumulate and go out as a single batch when it completes, so
     * the follower does one fsync per batch instead of one per proposal. If a request
     * stalls longer than a heartbeat interval, we send anyway so the follower doesn't time
     * out and start an election.
     */
    private void replicate(String peer) {
        Long since = inflightSince.get(peer);
        if (since != null && now() - since < config.heartbeatMs()) {
            resendPending.add(peer);
            return;
        }
        sendAppend(peer);
    }

    private void sendAppend(String peer) {
        long ni = nextIndex.get(peer);
        if (ni <= log.snapshotIndex()) {
            sendSnapshot(peer); // follower is so far behind that the entries it needs were compacted
            return;
        }
        long sendRound = round;
        inflightSince.put(peer, now());
        long prevIndex = ni - 1;
        AppendEntries req = new AppendEntries(currentTerm, id, prevIndex, log.term(prevIndex), log.from(ni, config.maxEntriesPerAppend()), commitIndex);
        transport.appendEntries(peer, req).whenComplete((reply, err) -> onAppendDone(peer, req, reply, err, sendRound));
    }

    private synchronized void onAppendDone(String peer, AppendEntries req, AppendReply reply, Throwable err, long sendRound) {
        inflightSince.remove(peer);
        if (!running || err != null) return; // unreachable peer: the next heartbeat retries (no tight retry loop)
        onAppendReply(peer, req, reply, sendRound);
        if (running && role == Role.LEADER && currentTerm == req.term() && !inflightSince.containsKey(peer)
                && (resendPending.remove(peer) || nextIndex.get(peer) <= log.lastIndex())) {
            sendAppend(peer); // ship everything that accumulated while we waited
        }
    }

    private synchronized void onAppendReply(String peer, AppendEntries req, AppendReply reply, long sendRound) {
        if (!running) return;
        if (reply.term() > currentTerm) {
            stepDown(reply.term());
            return;
        }
        if (role != Role.LEADER || currentTerm != req.term()) return; // stale reply from an older term
        lastContact.put(peer, now());
        ackedRound.merge(peer, sendRound, Math::max); // peer still accepts us as leader (for ReadIndex)

        if (reply.success()) {
            long match = req.prevLogIndex() + req.entries().size();
            if (match > matchIndex.get(peer)) matchIndex.put(peer, match);
            nextIndex.put(peer, Math.max(nextIndex.get(peer), match + 1));
            advanceCommitIndex();
            serveReads();
        } else {
            long ni;
            if (reply.conflictTerm() >= 0) {
                long last = log.lastIndexOfTerm(reply.conflictTerm());
                ni = last >= 0 ? last + 1 : reply.conflictIndex();
            } else {
                ni = reply.conflictIndex();
            }
            nextIndex.put(peer, Math.max(matchIndex.get(peer) + 1, Math.min(ni, log.lastIndex() + 1)));
            resendPending.add(peer); // retry from the new nextIndex right away (onAppendDone sends it)
        }
    }

    @Override
    public synchronized AppendReply handleAppendEntries(AppendEntries req) {
        if (!running) throw new IllegalStateException("node " + id + " is not running");
        if (req.term() < currentTerm) return new AppendReply(currentTerm, false, 0, -1, 0);
        if (req.term() > currentTerm || role != Role.FOLLOWER) stepDown(req.term());
        leaderId = req.leaderId();
        resetElectionTimer();

        long prevIndex = req.prevLogIndex();
        long prevTerm = req.prevLogTerm();
        List<LogEntry> entries = req.entries();

        // Entries covered by our snapshot are committed, hence identical: skip them.
        if (prevIndex < log.snapshotIndex()) {
            if (prevIndex + entries.size() <= log.snapshotIndex()) {
                return new AppendReply(currentTerm, true, prevIndex + entries.size(), -1, 0);
            }
            int skip = (int) (log.snapshotIndex() - prevIndex);
            entries = entries.subList(skip, entries.size());
            prevIndex = log.snapshotIndex();
            prevTerm = log.snapshotTerm();
        }

        // Consistency check: we must have the entry right before the new ones.
        if (prevIndex > log.lastIndex()) {
            return new AppendReply(currentTerm, false, 0, -1, log.lastIndex() + 1);
        }
        long ourTerm = log.term(prevIndex);
        if (ourTerm != prevTerm) {
            return new AppendReply(currentTerm, false, 0, ourTerm, log.firstIndexOfTerm(ourTerm));
        }

        List<LogEntry> toAppend = new ArrayList<>();
        for (LogEntry e : entries) {
            if (!toAppend.isEmpty()) {
                toAppend.add(e);
                continue;
            }
            if (e.index() <= log.lastIndex()) {
                if (log.term(e.index()) == e.term()) continue; // already have it
                if (e.index() <= commitIndex) {
                    // Raft guarantees this never happens; if it did, safety is broken.
                    throw new IllegalStateException("SAFETY VIOLATION: truncating committed entry " + e.index() + " on " + id);
                }
                log.truncateFrom(e.index());
                storage.truncateFrom(e.index());
            }
            toAppend.add(e);
        }
        if (!toAppend.isEmpty()) {
            for (LogEntry e : toAppend) log.append(e);
            storage.append(toAppend); // durable before we acknowledge
        }
        persistedIndex = log.lastIndex();

        long lastNew = prevIndex + entries.size();
        if (req.leaderCommit() > commitIndex) {
            commitIndex = Math.min(req.leaderCommit(), lastNew);
            applyCommitted();
        }
        return new AppendReply(currentTerm, true, lastNew, -1, 0);
    }

    /**
     * Commit rule (5.3 + 5.4.2): an entry is committed once a majority stores it, but a
     * leader only counts replicas for entries from its *own* term. Earlier-term entries
     * commit indirectly. Counting them directly is the classic "Figure 8" bug.
     */
    private void advanceCommitIndex() {
        for (long n = log.lastIndex(); n > commitIndex; n--) {
            if (log.term(n) != currentTerm) break;
            int count = n <= persistedIndex ? 1 : 0; // the leader counts itself only once the entry is on its disk
            for (String peer : peers) if (matchIndex.get(peer) >= n) count++;
            if (hasMajority(count)) {
                commitIndex = n;
                applyCommitted();
                return;
            }
        }
    }

    private void applyCommitted() {
        while (lastApplied < commitIndex) {
            lastApplied++;
            LogEntry e = log.get(lastApplied);
            Object result = e.isNoop() ? null : stateMachine.apply(e);
            observer.onApplied(id, e);
            Pending p = pending.remove(lastApplied);
            if (p != null) {
                if (p.term() == e.term()) p.future().complete(result);
                else p.future().completeExceptionally(new NotLeaderException(leaderId, "entry was overwritten by a newer leader"));
            }
        }
        serveReads();
        maybeSnapshot();
    }

    // ================================================================ client API

    /** Replicates a command; completes with the state machine's result once committed and applied. */
    public synchronized CompletableFuture<Object> propose(String command) {
        if (!running || role != Role.LEADER) return CompletableFuture.failedFuture(new NotLeaderException(leaderId, "not the leader"));
        LogEntry e = new LogEntry(log.lastIndex() + 1, currentTerm, command);
        log.append(e);
        unflushed.add(e);
        CompletableFuture<Object> f = new CompletableFuture<>();
        pending.put(e.index(), new Pending(currentTerm, f));
        scheduleFlush();
        return f;
    }

    /**
     * Group commit. Under load, many proposals arrive while one fsync is in progress; they
     * are all persisted by the next flush with a single fsync and replicated with a single
     * broadcast. Followers may persist entries before the leader does (Raft thesis 10.2.1);
     * safety holds because the leader doesn't count itself toward a majority until its own
     * copy is durable.
     */
    private void scheduleFlush() {
        if (flushScheduled) return;
        flushScheduled = true;
        scheduler.execute(this::flush);
    }

    private synchronized void flush() {
        flushScheduled = false;
        if (!running || unflushed.isEmpty()) return;
        flushNow();
        if (role == Role.LEADER) {
            if (peers.isEmpty()) advanceCommitIndex();
            else broadcastAppend();
        }
    }

    private void flushNow() {
        if (unflushed.isEmpty()) return;
        storage.append(List.copyOf(unflushed));
        unflushed.clear();
        persistedIndex = log.lastIndex();
    }

    /**
     * Linearizable read without writing to the log (ReadIndex):
     * 1. remember the current commit index,
     * 2. confirm we're still leader with a heartbeat round acknowledged by a majority,
     * 3. wait until that index is applied, then read.
     * A deposed leader on the wrong side of a partition can't complete step 2, so it can
     * never serve stale data.
     */
    @SuppressWarnings("unchecked")
    public synchronized <T> CompletableFuture<T> read(Function<StateMachine, T> fn) {
        if (!running || role != Role.LEADER) return CompletableFuture.failedFuture(new NotLeaderException(leaderId, "not the leader"));
        CompletableFuture<Object> f = new CompletableFuture<>();
        reads.add(new ReadRequest(Math.max(commitIndex, termStartIndex), round + 1, (Function<StateMachine, Object>) fn, f));
        broadcastAppend();
        serveReads();
        return (CompletableFuture<T>) f;
    }

    /** Possibly-stale read from this node's local state (fast, but not linearizable). */
    public synchronized <T> T readLocal(Function<StateMachine, T> fn) {
        return fn.apply(stateMachine);
    }

    private void serveReads() {
        Iterator<ReadRequest> it = reads.iterator();
        while (it.hasNext()) {
            ReadRequest r = it.next();
            if (!r.confirmed) {
                int acks = 1;
                for (String peer : peers) if (ackedRound.getOrDefault(peer, 0L) >= r.round) acks++;
                r.confirmed = hasMajority(acks);
            }
            if (r.confirmed && lastApplied >= r.readIndex) {
                it.remove();
                try {
                    r.future.complete(r.fn.apply(stateMachine));
                } catch (RuntimeException ex) {
                    r.future.completeExceptionally(ex);
                }
            }
        }
    }

    // ================================================================ snapshots

    private void maybeSnapshot() {
        if (log.size() <= config.snapshotThreshold() || lastApplied <= log.snapshotIndex()) return;
        flushNow();
        long idx = lastApplied;
        long term = log.term(idx);
        snapshotData = stateMachine.snapshot();
        log.compactTo(idx, term);
        storage.saveSnapshot(idx, term, snapshotData, log.all());
    }

    private void sendSnapshot(String peer) {
        long sendRound = round;
        inflightSince.put(peer, now());
        InstallSnapshot req = new InstallSnapshot(currentTerm, id, log.snapshotIndex(), log.snapshotTerm(), snapshotData);
        transport.installSnapshot(peer, req).whenComplete((reply, err) -> onSnapshotDone(peer, req, reply, err, sendRound));
    }

    private synchronized void onSnapshotDone(String peer, InstallSnapshot req, SnapshotReply reply, Throwable err, long sendRound) {
        inflightSince.remove(peer);
        if (err == null) onSnapshotReply(peer, req, reply, sendRound);
    }

    private synchronized void onSnapshotReply(String peer, InstallSnapshot req, SnapshotReply reply, long sendRound) {
        if (!running) return;
        if (reply.term() > currentTerm) {
            stepDown(reply.term());
            return;
        }
        if (role != Role.LEADER || currentTerm != req.term()) return;
        lastContact.put(peer, now());
        ackedRound.merge(peer, sendRound, Math::max);
        matchIndex.put(peer, Math.max(matchIndex.get(peer), req.lastIncludedIndex()));
        nextIndex.put(peer, Math.max(nextIndex.get(peer), req.lastIncludedIndex() + 1));
        if (nextIndex.get(peer) <= log.lastIndex() && !inflightSince.containsKey(peer)) sendAppend(peer);
    }

    @Override
    public synchronized SnapshotReply handleInstallSnapshot(InstallSnapshot req) {
        if (!running) throw new IllegalStateException("node " + id + " is not running");
        if (req.term() < currentTerm) return new SnapshotReply(currentTerm);
        if (req.term() > currentTerm || role != Role.FOLLOWER) stepDown(req.term());
        leaderId = req.leaderId();
        resetElectionTimer();
        if (req.lastIncludedIndex() <= commitIndex) return new SnapshotReply(currentTerm); // nothing new
        if (log.term(req.lastIncludedIndex()) == req.lastIncludedTerm()) log.compactTo(req.lastIncludedIndex(), req.lastIncludedTerm());
        else log.resetTo(req.lastIncludedIndex(), req.lastIncludedTerm());
        stateMachine.restore(req.data());
        snapshotData = req.data();
        commitIndex = Math.max(commitIndex, req.lastIncludedIndex());
        lastApplied = req.lastIncludedIndex();
        storage.saveSnapshot(req.lastIncludedIndex(), req.lastIncludedTerm(), req.data(), log.all());
        persistedIndex = log.lastIndex();
        return new SnapshotReply(currentTerm);
    }

    // ================================================================ helpers

    private void appendLocal(LogEntry e) {
        flushNow();
        log.append(e);
        storage.append(List.of(e));
        persistedIndex = e.index();
    }

    private boolean hasMajority(int count) {
        return count > (peers.size() + 1) / 2;
    }

    private boolean hasQuorumContact(long now) {
        int reachable = 1;
        for (String peer : peers) if (now - lastContact.getOrDefault(peer, 0L) <= config.electionTimeoutMaxMs()) reachable++;
        return hasMajority(reachable);
    }

    private void failPending(String reason) {
        NotLeaderException ex = new NotLeaderException(null, reason);
        pending.values().forEach(p -> p.future().completeExceptionally(ex));
        pending.clear();
        reads.forEach(r -> r.future.completeExceptionally(ex));
        reads.clear();
    }

    private static long now() {
        return System.nanoTime() / 1_000_000;
    }

    // ================================================================ introspection

    public String id() {
        return id;
    }

    public synchronized Role role() {
        return role;
    }

    public synchronized long term() {
        return currentTerm;
    }

    public synchronized String leaderId() {
        return leaderId;
    }

    public synchronized boolean isRunning() {
        return running;
    }

    public synchronized long commitIndex() {
        return commitIndex;
    }

    public synchronized long lastApplied() {
        return lastApplied;
    }

    public synchronized long snapshotIndex() {
        return log.snapshotIndex();
    }

    public synchronized Map<String, Object> status() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("role", role.name());
        m.put("term", currentTerm);
        m.put("leader", leaderId);
        m.put("commitIndex", commitIndex);
        m.put("lastApplied", lastApplied);
        m.put("lastLogIndex", log.lastIndex());
        m.put("snapshotIndex", log.snapshotIndex());
        m.put("logEntriesInMemory", log.size());
        if (role == Role.LEADER) m.put("matchIndex", new LinkedHashMap<>(matchIndex));
        return m;
    }
}
