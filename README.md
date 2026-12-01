<div align="center">

# RaftKV

**A distributed, fault-tolerant key-value database built on a from-scratch implementation of the Raft consensus algorithm, in pure Java 25 with zero dependencies.**

The same idea that powers **etcd** (Kubernetes' brain), **Consul** and **CockroachDB**: a cluster of servers that agrees on every write, keeps working when machines crash or the network splits, and never loses or reorders a committed write.

![Java](https://img.shields.io/badge/Java-25-orange?logo=openjdk&logoColor=white)
![Dependencies](https://img.shields.io/badge/runtime%20dependencies-0-brightgreen)
![Chaos tested](https://img.shields.io/badge/chaos%20tested-381%20faults%2C%200%20violations-8b5cf6)
![Virtual threads](https://img.shields.io/badge/server-virtual%20threads-blue)

<img src="docs/failover.png" alt="Live dashboard right after killing the leader" width="900" />

<sub>The live dashboard ~1 second after the leader (n1) was killed: n2 and n3 split the vote in term 4, n2 won term 5, and writes continued.</sub>

</div>

---

## What it does

- **Replicated, strongly consistent storage:** every write is committed by a majority before it's acknowledged; reads are **linearizable** (you always see the latest committed value).
- **Automatic failover:** kill the leader and a new one is elected in ~1 s. Clients follow the leader automatically.
- **Partition tolerance:** a leader cut off on the minority side of a network split **steps down** and can neither commit writes nor serve stale reads.
- **Durability:** CRC-checksummed, fsync'd write-ahead log plus snapshots; survives a full-cluster power loss and torn writes.
- **Exactly-once writes:** client retries never apply a command twice.
- **etcd-style API:** `PUT/GET/DELETE /kv/{key}`, compare-and-swap, prefix listing, per-key revisions; followers `307`-redirect to the leader so `curl -L` works against any node.
- **Live dashboard:** watch roles, terms and replication in real time; stop and start nodes to see elections happen.

## Raft, implemented

Following **Figure 2 of the [Raft paper](https://raft.github.io/raft.pdf)** precisely, plus the extensions real systems need:

| Mechanism | What it guarantees | Where |
|---|---|---|
| **Leader election** with randomized timeouts | One leader per term; split votes resolve quickly | `RaftNode.startElection`, `handleRequestVote` |
| **Election restriction** (§5.4.1) | A candidate with a stale log can't win, so leaders always hold every committed entry | `handleRequestVote` |
| **Log replication + consistency check** | Logs that agree at an index agree on everything before it (Log Matching) | `handleAppendEntries` |
| **Commit only current-term entries by counting** (§5.4.2) | Avoids the famous **"Figure 8"** anomaly where a "committed" entry is later overwritten | `advanceCommitIndex` |
| **No-op on election** (§8) | Commits inherited entries promptly; marks when ReadIndex reads become safe | `becomeLeader` |
| **Fast log backtracking** (§5.3) | Leader skips a whole conflicting term per round trip, not one entry | `onAppendReply` |
| **ReadIndex linearizable reads** (thesis §6.4) | Reads without writing to the log, but confirmed by a quorum heartbeat, so a deposed leader can't return stale data | `RaftNode.read` |
| **CheckQuorum** | A leader that can't reach a majority steps down instead of accepting writes that will never commit | `tick` |
| **Snapshots + InstallSnapshot** (§7) | Bounded log size; far-behind followers catch up from a snapshot | `maybeSnapshot`, `handleInstallSnapshot` |
| **Client sessions** (§8) | Exactly-once semantics for retried commands | `KvStateMachine.apply` |
| **Durable before reply** | Term, vote and log entries hit disk *before* any RPC response, so a restarted node never contradicts itself | `FileStorage` |

## Performance engineering

Measured on one Windows laptop running all 3 nodes **and** the benchmark client. Every write is fsync'd to disk on a majority before it's acknowledged (`raftkv client bench`).

| | 16 concurrent clients | 64 concurrent clients |
|---|---:|---:|
| Baseline (fsync per write, under the node lock) | 123 writes/s · p50 88 ms | 317 writes/s · p50 178 ms |
| **+ Group commit** | 201 writes/s · p50 60 ms | 541 writes/s · p50 73 ms |
| **+ Per-follower flow control** | **377 writes/s · p50 34 ms** | **759 writes/s · p50 60 ms** |

**3.1× throughput, 61% lower median latency.** Two classic storage-system optimizations:

1. **Group commit.** Proposals that arrive while an fsync is in progress are persisted together by the *next* fsync, with one disk flush and one broadcast per batch. The leader may replicate entries before its own copy is durable (Raft thesis §10.2.1), but it only counts itself toward a majority once it is.
2. **Flow control / batching to followers.** At most one replication RPC is in flight per follower. Entries that accumulate meanwhile ship as one batch when it returns, so followers fsync once per batch too. If an RPC stalls past a heartbeat interval, a heartbeat goes out anyway so the follower doesn't start a spurious election.

## Fault-injection testing

Distributed systems bugs hide in rare interleavings, so RaftKV ships a **deterministic-style simulator**: whole clusters run inside one JVM over an in-memory network that can **partition** nodes, **drop** messages and add random **delays**, while nodes **crash** and **restart** from their persisted state.

An `Invariants` observer watches every node and fails the run on any violation of Raft's core safety properties:
- **Election Safety:** never two leaders in the same term.
- **State Machine Safety:** never two nodes applying different commands at the same log index.

```
$ java -jar target/raftkv.jar simulate

  PASS  json-codec-roundtrip                       valid documents round-trip; 7 malformed inputs rejected
  PASS  elects-exactly-one-stable-leader           leader n5 in term 1, stable for 1.5s
  PASS  replicates-and-converges                   200 writes committed in 1836ms; 3/3 replicas identical
  PASS  survives-leader-crash                      failover n1 -> n5 in 178ms; no committed write lost
  PASS  minority-partition-cannot-commit-or-read   isolated leader stepped down; its write never committed; stale read refused
  PASS  lagging-follower-catches-up-via-snapshot   leader compacted log to index 255; follower restored via InstallSnapshot
  PASS  exactly-once-on-client-retry               retried request returned the cached result; applied exactly once
  PASS  full-cluster-restart-from-disk             all 3 nodes killed and restarted from disk; 30/30 keys intact
  PASS  torn-write-recovery                        torn tail detected by length/CRC check and truncated
  PASS  chaos-crashes-partitions-drops             25 faults over 15s, 190 writes acked, 674 msgs dropped; 0 safety violations
```

**Chaos campaign:** 8 seeds × 30 s, with random crashes (including the leader), 2/3 and 1/4 network partitions and 10% message loss:
**381 faults injected, 72 elections, ~13,000 messages dropped, 0 safety violations, and every acknowledged write present afterwards.**

The same scenarios run as JUnit tests (`mvn verify`) and in CI, plus extended 60-second chaos runs.

## Quick start

Requires **JDK 21+** (built with 25). No Maven or other tools needed.

```bash
./scripts/build.sh            # Windows: .\scripts\build.ps1   -> target/raftkv.jar
./scripts/cluster.sh          # Windows: .\scripts\cluster.ps1 -> 3 nodes on :9001-9003
```

Open **http://localhost:9001** for the dashboard: write keys, then click **Stop** on the leader.

```bash
# CLI client (finds the leader, retries safely)
java -jar target/raftkv.jar client put greeting "hello raft"
java -jar target/raftkv.jar client get greeting
java -jar target/raftkv.jar client cas greeting "hello raft" "hello consensus"
java -jar target/raftkv.jar client list user:
java -jar target/raftkv.jar client bench 2000 16

# Or plain HTTP against ANY node (followers redirect to the leader)
curl -L -X PUT --data "alice" localhost:9002/kv/user:1
curl -L localhost:9003/kv/user:1
curl localhost:9001/kv/user:1?consistency=stale     # fast local read, may be stale
```

**Docker:** `docker compose up --build` starts a 3-node cluster (dashboard at http://localhost:9001).
**Maven:** `mvn verify` runs all scenarios as JUnit tests.

## API

| Method | Path | Description |
|---|---|---|
| `PUT` | `/kv/{key}` | Write (body = value). Headers `X-Client-Id` + `X-Request-Id` make retries exactly-once |
| `GET` | `/kv/{key}` | Linearizable read (ReadIndex). `?consistency=stale` reads locally |
| `DELETE` | `/kv/{key}` | Delete |
| `POST` | `/kv/{key}?cas` | Compare-and-swap: `{"expected": "old" \| null, "value": "new"}` |
| `GET` | `/kv?prefix=user:&limit=100` | Ordered prefix scan |
| `GET` | `/status`, `/cluster` | Node / cluster introspection |
| `POST` | `/raft/vote`, `/raft/append`, `/raft/snapshot` | Peer RPCs (internal) |
| `POST` | `/admin/stop`, `/admin/start` | Failure injection, **off by default** (`--enable-admin true`) |

Writes return `200` once committed and applied, `307` from followers, `503` during an election, and `504` if the commit timed out, in which case the outcome is unknown and the client should retry with the same request id.

## Architecture

```mermaid
flowchart LR
    C[Client / curl / dashboard] -- HTTP --> L

    subgraph Cluster
        L[Leader n2<br/>RaftNode + KvStateMachine]
        F1[Follower n1]
        F3[Follower n3]
    end

    L -- AppendEntries / heartbeats --> F1
    L -- AppendEntries / heartbeats --> F3
    F1 -. RequestVote on timeout .-> F3

    L --- D2[(WAL + snapshot)]
    F1 --- D1[(WAL + snapshot)]
    F3 --- D3[(WAL + snapshot)]
```

```
src/main/java/com/raftkv/
├── raft/        RaftNode (the algorithm), RaftLog, Messages (RPCs), Transport/Storage/StateMachine interfaces,
│                FileStorage (CRC'd WAL, atomic metadata), MemoryStorage
├── kv/          KvStateMachine: ordered map, revisions, CAS, client sessions, snapshots
├── net/         HttpTransport (JDK HttpClient), NodeServer (JDK HttpServer on virtual threads), KvClient
├── sim/         SimNetwork (partitions/drops/delays), SimCluster, Invariants, Scenarios
└── json/        Dependency-free JSON codec
```

**Design choices:**
- **One monitor per node.** Every state transition happens under the node's lock, and RPCs are sent asynchronously, so no lock is ever held while waiting on the network. Simple to reason about, and the chaos tests back it up.
- **Pluggable `Transport` and `Storage`.** The exact same `RaftNode` runs over HTTP with fsync'd files in production and over the in-memory fault-injecting network in tests.
- **Zero dependencies.** JSON, HTTP, persistence and tests run on the JDK alone, which keeps a 95 KB jar and no supply-chain surface.

## Limitations and next steps

- **Static membership.** Adding or removing nodes at runtime needs joint consensus or single-server changes (paper §6).
- **Pre-vote** (thesis §9.6) would stop a partitioned node from disrupting the cluster with an inflated term when it rejoins.
- **Snapshots are sent in one message**; huge state machines would need chunked transfer.
- **Leader leases** could serve reads without a heartbeat round, at the cost of trusting clocks.
- **No TLS or auth** between nodes; fine for a lab, not for an untrusted network.

## References

- Diego Ongaro & John Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014)
- Diego Ongaro, *Consensus: Bridging Theory and Practice* (PhD thesis, 2014): ReadIndex, CheckQuorum, pre-vote
- The etcd/raft and MIT 6.5840 (6.824) designs, for API and testing inspiration

## License

MIT
