package com.raftkv;

import com.raftkv.net.KvClient;
import com.raftkv.net.NodeServer;
import com.raftkv.sim.Scenarios;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Command line:
 * <pre>
 *   raftkv node --id n1 --port 9001 --peers n1=http://localhost:9001,... [--data ./data] [--enable-admin true]
 *   raftkv client --nodes http://localhost:9001,... put|get|delete|cas|list ...
 *   raftkv simulate [scenario-name] [--chaos-seconds 30]
 * </pre>
 */
public final class Main {
    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            usage();
            return;
        }
        Map<String, String> opts = options(args);
        switch (args[0]) {
            case "node" -> NodeServer.run(
                    require(opts, "id"),
                    Integer.parseInt(require(opts, "port")),
                    require(opts, "peers"),
                    Path.of(opts.getOrDefault("data", "./data")),
                    Boolean.parseBoolean(opts.getOrDefault("enable-admin", "false")));
            case "client" -> System.exit(KvClient.cli(opts.getOrDefault("nodes", "http://localhost:9001,http://localhost:9002,http://localhost:9003"), positional(args)));
            case "simulate" -> System.exit(simulate(args.length > 1 && !args[1].startsWith("--") ? args[1] : null, opts));
            default -> usage();
        }
    }

    private static int simulate(String only, Map<String, String> opts) {
        Map<String, Supplier<String>> scenarios = new LinkedHashMap<>(Scenarios.all());
        if (opts.containsKey("chaos-seconds")) {
            long ms = Long.parseLong(opts.get("chaos-seconds")) * 1000;
            long seed = Long.parseLong(opts.getOrDefault("seed", "42"));
            scenarios.put("chaos-crashes-partitions-drops", () -> Scenarios.chaos(ms, seed));
        }
        int failed = 0;
        System.out.println("RaftKV fault-injection simulator\n");
        for (Map.Entry<String, Supplier<String>> s : scenarios.entrySet()) {
            if (only != null && !s.getKey().equals(only)) continue;
            long t = System.nanoTime();
            try {
                String summary = s.getValue().get();
                System.out.printf("  PASS  %-44s %6dms  %s%n", s.getKey(), (System.nanoTime() - t) / 1_000_000, summary);
            } catch (Throwable e) {
                failed++;
                System.out.printf("  FAIL  %-44s %6dms  %s%n", s.getKey(), (System.nanoTime() - t) / 1_000_000, e);
                if (e.getCause() != null) System.out.println("        cause: " + e.getCause());
            }
        }
        System.out.println(failed == 0 ? "\nAll scenarios passed." : "\n" + failed + " scenario(s) FAILED.");
        return failed == 0 ? 0 : 1;
    }

    private static Map<String, String> options(String[] args) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 1; i < args.length; i++) {
            if (args[i].startsWith("--") && i + 1 < args.length) m.put(args[i].substring(2), args[++i]);
        }
        return m;
    }

    private static String[] positional(String[] args) {
        java.util.List<String> out = new java.util.ArrayList<>();
        for (int i = 1; i < args.length; i++) {
            if (args[i].startsWith("--")) i++;
            else out.add(args[i]);
        }
        return out.toArray(String[]::new);
    }

    private static String require(Map<String, String> opts, String key) {
        String v = opts.get(key);
        if (v == null) throw new IllegalArgumentException("missing --" + key);
        return v;
    }

    private static void usage() {
        System.out.println("""
                Usage:
                  raftkv node --id n1 --port 9001 --peers n1=http://localhost:9001,n2=http://localhost:9002,n3=http://localhost:9003 [--data ./data] [--enable-admin true]
                  raftkv client [--nodes url,url,...] put <key> <value> | get <key> | delete <key> | cas <key> <expected|-> <value> | list [prefix] | bench [writes] [concurrency]
                  raftkv simulate [scenario] [--chaos-seconds N] [--seed S]""");
    }
}
