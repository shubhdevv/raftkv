package com.raftkv.raft;

import com.raftkv.raft.Messages.AppendEntries;
import com.raftkv.raft.Messages.AppendReply;
import com.raftkv.raft.Messages.InstallSnapshot;
import com.raftkv.raft.Messages.RequestVote;
import com.raftkv.raft.Messages.SnapshotReply;
import com.raftkv.raft.Messages.VoteReply;
import java.util.concurrent.CompletableFuture;

/**
 * How a node talks to its peers. Asynchronous by design: Raft never blocks waiting
 * for one slow or dead peer. Implemented over HTTP for real clusters and in memory
 * (with injectable partitions, drops and delays) for the fault-injection simulator.
 */
public interface Transport {
    CompletableFuture<VoteReply> requestVote(String target, RequestVote request);

    CompletableFuture<AppendReply> appendEntries(String target, AppendEntries request);

    CompletableFuture<SnapshotReply> installSnapshot(String target, InstallSnapshot request);

    /** Server side: the node that handles incoming RPCs. */
    interface Handler {
        VoteReply handleRequestVote(RequestVote request);

        AppendReply handleAppendEntries(AppendEntries request);

        SnapshotReply handleInstallSnapshot(InstallSnapshot request);
    }
}
