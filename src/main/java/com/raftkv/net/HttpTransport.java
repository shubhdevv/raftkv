package com.raftkv.net;

import com.raftkv.json.Json;
import com.raftkv.raft.Messages.AppendEntries;
import com.raftkv.raft.Messages.AppendReply;
import com.raftkv.raft.Messages.InstallSnapshot;
import com.raftkv.raft.Messages.RequestVote;
import com.raftkv.raft.Messages.SnapshotReply;
import com.raftkv.raft.Messages.VoteReply;
import com.raftkv.raft.Transport;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.function.Function;

/** Raft RPCs as JSON over HTTP/1.1 using the JDK's async HttpClient. */
public final class HttpTransport implements Transport {
    private final Map<String, String> peerUrls;
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(300))
            .executor(Executors.newVirtualThreadPerTaskExecutor())
            .build();

    public HttpTransport(Map<String, String> peerUrls) {
        this.peerUrls = Map.copyOf(peerUrls);
    }

    @Override
    public CompletableFuture<VoteReply> requestVote(String target, RequestVote request) {
        return post(target, "/raft/vote", request.toMap(), VoteReply::fromMap);
    }

    @Override
    public CompletableFuture<AppendReply> appendEntries(String target, AppendEntries request) {
        return post(target, "/raft/append", request.toMap(), AppendReply::fromMap);
    }

    @Override
    public CompletableFuture<SnapshotReply> installSnapshot(String target, InstallSnapshot request) {
        return post(target, "/raft/snapshot", request.toMap(), SnapshotReply::fromMap);
    }

    private <T> CompletableFuture<T> post(String target, String path, Map<String, Object> body, Function<Map<String, Object>, T> decode) {
        String base = peerUrls.get(target);
        if (base == null) return CompletableFuture.failedFuture(new IllegalArgumentException("unknown peer " + target));
        HttpRequest req = HttpRequest.newBuilder(URI.create(base + path))
                .timeout(Duration.ofMillis(1500))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(Json.write(body)))
                .build();
        return http.sendAsync(req, HttpResponse.BodyHandlers.ofString()).thenApply(res -> {
            if (res.statusCode() != 200) throw new RuntimeException(new IOException(target + " returned HTTP " + res.statusCode()));
            return decode.apply(Json.parseObject(res.body()));
        });
    }
}
