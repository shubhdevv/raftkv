package com.raftkv.net;

import com.raftkv.json.Json;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Cluster-aware client:
 * <ul>
 *   <li>finds the leader by following 307 redirects and remembers it;</li>
 *   <li>retries on 503 (election in progress), 504 and connection errors, with backoff;</li>
 *   <li>sends a stable (client id, request id) with every write so retries are applied
 *       exactly once, even when the first attempt committed but its reply was lost.</li>
 * </ul>
 */
public final class KvClient {
    public record Response(int status, Map<String, Object> body) {}

    private final List<String> nodes;
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(500))
            .followRedirects(HttpClient.Redirect.NEVER) // we handle redirects to learn the leader
            .build();
    private final String clientId = "cli-" + UUID.randomUUID().toString().substring(0, 8);
    private final AtomicLong requestSeq = new AtomicLong();
    private volatile String leaderUrl;

    public KvClient(List<String> nodes) {
        this.nodes = List.copyOf(nodes);
        this.leaderUrl = nodes.get(0);
    }

    public Response put(String key, String value) {
        return send("PUT", "/kv/" + enc(key), value, requestSeq.incrementAndGet());
    }

    public Response get(String key) {
        return send("GET", "/kv/" + enc(key), null, 0);
    }

    public Response delete(String key) {
        return send("DELETE", "/kv/" + enc(key), null, requestSeq.incrementAndGet());
    }

    public Response cas(String key, String expected, String value) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("expected", expected);
        body.put("value", value);
        return send("POST", "/kv/" + enc(key) + "?cas", Json.write(body), requestSeq.incrementAndGet());
    }

    public Response list(String prefix) {
        return send("GET", "/kv?prefix=" + enc(prefix), null, 0);
    }

    private Response send(String method, String path, String body, long requestId) {
        long deadline = System.currentTimeMillis() + 10_000;
        int attempt = 0;
        String target = leaderUrl;
        IOException lastError = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(target + path)).timeout(Duration.ofSeconds(6));
                if (requestId > 0) b.header("X-Client-Id", clientId).header("X-Request-Id", Long.toString(requestId));
                b.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
                HttpResponse<String> res = http.send(b.build(), HttpResponse.BodyHandlers.ofString());
                int status = res.statusCode();
                if (status == 307) {
                    String loc = res.headers().firstValue("Location").orElse(null);
                    if (loc != null) {
                        target = loc.substring(0, loc.indexOf("/", 8)); // scheme://host:port
                        leaderUrl = target;
                        continue;
                    }
                }
                if (status == 503 || status == 504) {
                    backoff(attempt++);
                    continue; // election in progress or commit timeout: safe to retry (same request id)
                }
                leaderUrl = target;
                Map<String, Object> parsed = res.body().isEmpty() ? Map.of() : Json.parseObject(res.body());
                return new Response(status, parsed);
            } catch (IOException e) {
                lastError = e;
                // Node down: try another one.
                List<String> others = new ArrayList<>(nodes);
                others.remove(target);
                Collections.shuffle(others);
                target = others.isEmpty() ? target : others.get(0);
                backoff(attempt++);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        throw new RuntimeException("request failed after retries" + (lastError == null ? "" : ": " + lastError.getMessage()));
    }

    private static void backoff(int attempt) {
        try {
            Thread.sleep(Math.min(1000, 50L * (1L << Math.min(attempt, 5))));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20");
    }

    // ------------------------------------------------------------------ CLI

    public static int cli(String nodeSpec, String[] args) {
        if (args.length == 0) {
            System.err.println("commands: put <k> <v> | get <k> | delete <k> | cas <k> <expected|-> <v> | list [prefix] | bench [writes] [concurrency]");
            return 2;
        }
        KvClient c = new KvClient(Arrays.asList(nodeSpec.split(",")));
        Response r = switch (args[0]) {
            case "put" -> c.put(args[1], args[2]);
            case "get" -> c.get(args[1]);
            case "delete" -> c.delete(args[1]);
            case "cas" -> c.cas(args[1], args[2].equals("-") ? null : args[2], args[3]);
            case "list" -> c.list(args.length > 1 ? args[1] : "");
            case "bench" -> {
                bench(c, nodeSpec, args.length > 1 ? Integer.parseInt(args[1]) : 2000, args.length > 2 ? Integer.parseInt(args[2]) : 16);
                yield null;
            }
            default -> throw new IllegalArgumentException("unknown command " + args[0]);
        };
        if (r == null) return 0;
        System.out.println(r.status() + " " + Json.write(r.body()));
        return r.status() < 300 ? 0 : 1;
    }

    /** Concurrent write benchmark against a live cluster: throughput and latency percentiles. */
    private static void bench(KvClient warm, String nodeSpec, int writes, int concurrency) {
        warm.put("bench-warmup", "x");
        List<Long> latencies = Collections.synchronizedList(new ArrayList<>());
        AtomicLong next = new AtomicLong();
        long start = System.nanoTime();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int w = 0; w < concurrency; w++) {
                pool.submit(() -> {
                    KvClient c = new KvClient(Arrays.asList(nodeSpec.split(",")));
                    long i;
                    while ((i = next.getAndIncrement()) < writes) {
                        long t = System.nanoTime();
                        c.put("bench-" + i, "value-" + i);
                        latencies.add(System.nanoTime() - t);
                    }
                });
            }
        }
        double secs = (System.nanoTime() - start) / 1e9;
        List<Long> sorted = new ArrayList<>(latencies);
        Collections.sort(sorted);
        System.out.printf("%d writes, %d concurrent clients: %.0f writes/s | latency p50 %.1f ms, p95 %.1f ms, p99 %.1f ms%n",
                writes, concurrency, writes / secs, pct(sorted, 50), pct(sorted, 95), pct(sorted, 99));
    }

    private static double pct(List<Long> sorted, double p) {
        return sorted.get((int) Math.min(sorted.size() - 1, Math.floor(p / 100 * sorted.size()))) / 1e6;
    }
}
