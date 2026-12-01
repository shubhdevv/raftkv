package com.raftkv.net;

import com.raftkv.json.Json;
import com.raftkv.kv.KvStateMachine;
import com.raftkv.raft.FileStorage;
import com.raftkv.raft.Messages;
import com.raftkv.raft.NotLeaderException;
import com.raftkv.raft.RaftConfig;
import com.raftkv.raft.RaftNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * One RaftKV process: a Raft node plus its HTTP endpoints.
 *
 * <pre>
 *   POST /raft/vote | /raft/append | /raft/snapshot     peer-to-peer RPCs
 *   GET|PUT|DELETE /kv/{key}, POST /kv/{key}?cas        client API (linearizable)
 *   GET  /kv?prefix=&limit=                              range listing
 *   GET  /status, /cluster                               introspection (dashboard)
 *   POST /admin/stop | /admin/start                      fault injection (only with --enable-admin true)
 *   GET  /                                               live cluster dashboard
 * </pre>
 *
 * Non-leaders answer client requests with 307 Temporary Redirect to the leader, so
 * {@code curl -L} and the bundled client just work against any node.
 */
public final class NodeServer {
    private static final long COMMIT_TIMEOUT_MS = 5_000;

    private final String id;
    private final Map<String, String> urls;
    private final FileStorage storage;
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private final HttpTransport transport;
    private final boolean adminEnabled;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(300)).build();
    private volatile RaftNode node;
    private volatile KvStateMachine kv;

    NodeServer(String id, Map<String, String> urls, Path dataDir, boolean adminEnabled) {
        this.id = id;
        this.urls = urls;
        this.storage = new FileStorage(dataDir.resolve(id));
        this.transport = new HttpTransport(urls);
        this.adminEnabled = adminEnabled;
    }

    public static void run(String id, int port, String peerSpec, Path dataDir) throws IOException {
        run(id, port, peerSpec, dataDir, Boolean.parseBoolean(System.getProperty("raftkv.admin", System.getenv().getOrDefault("RAFTKV_ADMIN", "false"))));
    }

    public static void run(String id, int port, String peerSpec, Path dataDir, boolean admin) throws IOException {
        Map<String, String> urls = new LinkedHashMap<>();
        for (String part : peerSpec.split(",")) {
            String[] kv = part.split("=", 2);
            urls.put(kv[0].trim(), kv[1].trim());
        }
        if (!urls.containsKey(id)) throw new IllegalArgumentException("--peers must include this node (" + id + ")");
        NodeServer s = new NodeServer(id, urls, dataDir, admin);
        s.startNode();
        HttpServer server = s.listen(port);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(0);
            s.node.stop();
            s.storage.close();
        }));
        System.out.printf("RaftKV node %s listening on :%d (peers: %s)%s%n", id, port, urls.keySet(), admin ? " [admin endpoints ON]" : "");
    }

    private synchronized void startNode() {
        List<String> peers = new ArrayList<>(urls.keySet());
        peers.remove(id);
        kv = new KvStateMachine();
        node = new RaftNode(id, peers, transport, storage, kv, RaftConfig.defaults(), scheduler, new RaftNode.Observer() {
            @Override
            public void onLeaderElected(String nodeId, long term) {
                System.out.printf("[%s] elected leader for term %d%n", nodeId, term);
            }
        });
        node.start();
    }

    private HttpServer listen(int port) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 128);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor()); // one cheap virtual thread per request
        server.createContext("/raft/", this::handleRaft);
        server.createContext("/kv", this::handleKv);
        server.createContext("/status", ex -> json(ex, 200, status()));
        server.createContext("/cluster", this::handleCluster);
        server.createContext("/admin/", this::handleAdmin);
        server.createContext("/", this::handleDashboard);
        server.start();
        return server;
    }

    // ------------------------------------------------------------------ raft RPCs

    private void handleRaft(HttpExchange ex) throws IOException {
        try {
            Map<String, Object> body = Json.parseObject(readBody(ex));
            RaftNode n = node;
            Map<String, Object> reply = switch (ex.getRequestURI().getPath()) {
                case "/raft/vote" -> n.handleRequestVote(Messages.RequestVote.fromMap(body)).toMap();
                case "/raft/append" -> n.handleAppendEntries(Messages.AppendEntries.fromMap(body)).toMap();
                case "/raft/snapshot" -> n.handleInstallSnapshot(Messages.InstallSnapshot.fromMap(body)).toMap();
                default -> null;
            };
            if (reply == null) json(ex, 404, error("unknown RPC"));
            else json(ex, 200, reply);
        } catch (IllegalStateException e) {
            json(ex, 503, error(e.getMessage())); // node stopped
        } catch (RuntimeException e) {
            json(ex, 400, error("bad RPC: " + e.getMessage()));
        }
    }

    // ------------------------------------------------------------------ client API

    private void handleKv(HttpExchange ex) throws IOException {
        if (preflight(ex)) return;
        RaftNode n = node;
        String path = ex.getRequestURI().getPath();
        Map<String, String> query = query(ex.getRequestURI());
        String method = ex.getRequestMethod();
        String key = path.startsWith("/kv/") ? URLDecoder.decode(path.substring(4), StandardCharsets.UTF_8) : null;
        boolean stale = "stale".equals(query.get("consistency"));

        if (!stale && n.role() != RaftNode.Role.LEADER) {
            redirectToLeader(ex, n.leaderId());
            return;
        }
        try {
            if (key == null || key.isEmpty()) {
                if (!method.equals("GET")) {
                    json(ex, 405, error("use /kv/{key}"));
                    return;
                }
                String prefix = query.getOrDefault("prefix", "");
                int limit = Integer.parseInt(query.getOrDefault("limit", "100"));
                List<Map<String, Object>> items = stale
                        ? n.readLocal(sm -> ((KvStateMachine) sm).list(prefix, limit))
                        : n.<List<Map<String, Object>>>read(sm -> ((KvStateMachine) sm).list(prefix, limit)).get(COMMIT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("items", items);
                json(ex, 200, out);
                return;
            }
            String clientId = ex.getRequestHeaders().getFirst("X-Client-Id");
            long requestId = parseLong(ex.getRequestHeaders().getFirst("X-Request-Id"));
            switch (method) {
                case "GET" -> {
                    KvStateMachine.Versioned v = stale
                            ? n.readLocal(sm -> ((KvStateMachine) sm).get(key))
                            : n.<KvStateMachine.Versioned>read(sm -> ((KvStateMachine) sm).get(key)).get(COMMIT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                    if (v == null) {
                        json(ex, 404, error("key not found"));
                        return;
                    }
                    Map<String, Object> out = new LinkedHashMap<>();
                    out.put("key", key);
                    out.put("value", v.value());
                    out.put("createRevision", v.createRevision());
                    out.put("modRevision", v.modRevision());
                    json(ex, 200, out);
                }
                case "PUT" -> commit(ex, n, KvStateMachine.put(key, readBody(ex), clientId, requestId));
                case "DELETE" -> commit(ex, n, KvStateMachine.delete(key, clientId, requestId));
                case "POST" -> {
                    if (!query.containsKey("cas")) {
                        json(ex, 400, error("POST requires ?cas"));
                        return;
                    }
                    Map<String, Object> body = Json.parseObject(readBody(ex));
                    commit(ex, n, KvStateMachine.cas(key, Json.getString(body, "expected"), Json.getString(body, "value"), clientId, requestId));
                }
                default -> json(ex, 405, error("method not allowed"));
            }
        } catch (ExecutionException e) {
            if (e.getCause() instanceof NotLeaderException nle) redirectToLeader(ex, nle.leaderHint());
            else json(ex, 500, error(String.valueOf(e.getCause())));
        } catch (TimeoutException e) {
            // We can't know whether it committed: tell the client so it retries with the same request id.
            json(ex, 504, error("timed out waiting for commit; outcome unknown, retry with the same X-Request-Id"));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            json(ex, 503, error("interrupted"));
        } catch (RuntimeException e) {
            json(ex, 400, error(e.getMessage()));
        }
    }

    private void commit(HttpExchange ex, RaftNode n, String command) throws IOException, ExecutionException, TimeoutException, InterruptedException {
        Object result = n.propose(command).get(COMMIT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        json(ex, 200, result);
    }

    private void redirectToLeader(HttpExchange ex, String leader) throws IOException {
        String url = leader == null ? null : urls.get(leader);
        if (url == null) {
            ex.getResponseHeaders().add("Retry-After", "1");
            json(ex, 503, error("no leader elected yet; retry shortly"));
            return;
        }
        URI u = ex.getRequestURI();
        ex.getResponseHeaders().add("Location", url + u.getRawPath() + (u.getRawQuery() == null ? "" : "?" + u.getRawQuery()));
        Map<String, Object> body = error("not the leader");
        body.put("leader", leader);
        body.put("leaderUrl", url);
        json(ex, 307, body);
    }

    // ------------------------------------------------------------------ introspection

    private Map<String, Object> status() {
        Map<String, Object> s = node.status();
        s.put("running", node.isRunning());
        s.put("keys", node.readLocal(sm -> ((KvStateMachine) sm).size()));
        s.put("url", urls.get(id));
        s.put("admin", adminEnabled);
        return s;
    }

    /** Aggregates /status from every node so the dashboard can poll one endpoint. */
    private void handleCluster(HttpExchange ex) throws IOException {
        List<Object> nodes = new ArrayList<>();
        for (Map.Entry<String, String> e : urls.entrySet()) {
            if (e.getKey().equals(id)) {
                nodes.add(status());
                continue;
            }
            try {
                HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(e.getValue() + "/status")).timeout(Duration.ofMillis(500)).build(), HttpResponse.BodyHandlers.ofString());
                nodes.add(Json.parse(r.body()));
            } catch (IOException | InterruptedException | RuntimeException err) {
                Map<String, Object> down = new LinkedHashMap<>();
                down.put("id", e.getKey());
                down.put("url", e.getValue());
                down.put("unreachable", true);
                nodes.add(down);
            }
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("nodes", nodes);
        json(ex, 200, out);
    }

    /** Lets the dashboard stop/start this node to demo failover. Disabled unless explicitly enabled. */
    private void handleAdmin(HttpExchange ex) throws IOException {
        if (preflight(ex)) return;
        if (!adminEnabled) {
            json(ex, 403, error("admin endpoints disabled (start with --enable-admin true)"));
            return;
        }
        if (!ex.getRequestMethod().equals("POST")) {
            json(ex, 405, error("POST only"));
            return;
        }
        switch (ex.getRequestURI().getPath()) {
            case "/admin/stop" -> {
                node.stop();
                storage.close();
                System.out.printf("[%s] stopped via admin endpoint%n", id);
            }
            case "/admin/start" -> {
                if (!node.isRunning()) {
                    startNode();
                    System.out.printf("[%s] restarted via admin endpoint%n", id);
                }
            }
            default -> {
                json(ex, 404, error("unknown admin action"));
                return;
            }
        }
        json(ex, 200, status());
    }

    private void handleDashboard(HttpExchange ex) throws IOException {
        if (!ex.getRequestURI().getPath().equals("/")) {
            json(ex, 404, error("not found"));
            return;
        }
        try (InputStream in = NodeServer.class.getResourceAsStream("/dashboard.html")) {
            byte[] html = in == null ? "dashboard missing".getBytes(StandardCharsets.UTF_8) : in.readAllBytes();
            ex.getResponseHeaders().add("Content-Type", "text/html; charset=utf-8");
            ex.sendResponseHeaders(200, html.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(html);
            }
        }
    }

    // ------------------------------------------------------------------ helpers

    private static String readBody(HttpExchange ex) throws IOException {
        try (InputStream in = ex.getRequestBody()) {
            byte[] b = in.readNBytes(4 * 1024 * 1024 + 1);
            if (b.length > 4 * 1024 * 1024) throw new IllegalArgumentException("request body too large");
            return new String(b, StandardCharsets.UTF_8);
        }
    }

    private static void json(HttpExchange ex, int status, Object body) throws IOException {
        byte[] bytes = Json.write(body).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        cors(ex);
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    /** The dashboard (served by one node) calls the other nodes directly, so allow cross-origin calls. */
    private static void cors(HttpExchange ex) {
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        ex.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, PUT, POST, DELETE, OPTIONS");
        ex.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type, X-Client-Id, X-Request-Id");
    }

    /** Answers CORS preflight requests; returns true if the request was one. */
    private static boolean preflight(HttpExchange ex) throws IOException {
        if (!ex.getRequestMethod().equals("OPTIONS")) return false;
        cors(ex);
        ex.sendResponseHeaders(204, -1);
        ex.close();
        return true;
    }

    private static Map<String, Object> error(String message) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("error", message);
        return m;
    }

    private static Map<String, String> query(URI uri) {
        Map<String, String> m = new LinkedHashMap<>();
        if (uri.getRawQuery() == null) return m;
        for (String p : uri.getRawQuery().split("&")) {
            String[] kv = p.split("=", 2);
            m.put(URLDecoder.decode(kv[0], StandardCharsets.UTF_8), kv.length > 1 ? URLDecoder.decode(kv[1], StandardCharsets.UTF_8) : "");
        }
        return m;
    }

    private static long parseLong(String s) {
        try {
            return s == null ? 0 : Long.parseLong(s);
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
