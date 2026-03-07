# DCache — Distributed Cache System Design

> **Audience:** Hiring manager and technical interview rounds.
> **Scope:** Complete system design for a distributed in-memory key-value cache.

---

## Table of Contents

1. [Problem Statement](#1-problem-statement)
2. [Goals & Non-Goals](#2-goals--non-goals)
3. [High-Level Architecture](#3-high-level-architecture)
4. [Core Concepts](#4-core-concepts)
5. [Data Model](#5-data-model)
6. [API Design](#6-api-design)
7. [Client SDK Design](#7-client-sdk-design)
8. [Sharding — Consistent Hashing](#8-sharding--consistent-hashing)
9. [Replication](#9-replication)
10. [Consistency Model — Tunable](#10-consistency-model--tunable)
11. [Cluster Membership — Gossip Protocol](#11-cluster-membership--gossip-protocol)
12. [Eviction & TTL](#12-eviction--ttl)
13. [Failure Handling](#13-failure-handling)
14. [Hot Keys & Cache Stampede](#14-hot-keys--cache-stampede)
15. [Security](#15-security)
16. [Backpressure & Rate Limiting](#16-backpressure--rate-limiting)
17. [Anti-Entropy & Replica Repair](#17-anti-entropy--replica-repair)
18. [Rolling Upgrades](#18-rolling-upgrades)
19. [Capacity Planning](#19-capacity-planning)
20. [Observability](#20-observability)
21. [Tech Stack Summary](#21-tech-stack-summary)
22. [Decisions Log](#22-decisions-log)

---

## 1. Problem Statement

Microservices frequently re-query the same data from a database or downstream service — user sessions,
product details, rate-limit counters, config values. This causes:

- High latency on hot data paths
- Unnecessary load on databases
- Repeated expensive computation

We are building **DCache** — a distributed, in-memory key-value cache that sits between microservices
and their data sources. Think of it as a simplified Redis that you designed and can explain
every line of to an interviewer.

```
                      ┌──────────────────────────────────────┐
  Microservice A ─────►                                      │
  Microservice B ─────►          DCache Cluster              ├──► Database / External API
  Microservice C ─────►   (3–20 nodes, in-memory K/V store)  │
                      └──────────────────────────────────────┘
```

**What makes it "distributed"?**
Data is spread across multiple nodes (machines) so no single node holds everything.
If one node dies, the system keeps running. If traffic grows, you add nodes.

---

## 2. Goals & Non-Goals

### Goals (must have)
| # | Goal | Why it matters |
|---|------|----------------|
| G1 | Sub-millisecond reads/writes for hot keys | Core value of a cache |
| G2 | Horizontal scalability — add nodes without downtime | Differentiates from a single-node cache |
| G3 | Tunable consistency — client chooses eventual or strong per-request | Teaches CAP theorem tradeoffs |
| G4 | Fault tolerance — survive 1 node failure without data loss | Replication |
| G5 | TTL & eviction (LRU, LFU) | Memory is finite |
| G6 | Cluster self-healing — detect node failures, rebalance data | Gossip + rebalancing |
| G7 | Observability — metrics, structured logs, tracing | Production-readiness signal |
| G8 | Key isolation between tenants via mandatory namespacing | Multi-service safety |
| G9 | Hot key mitigation and cache stampede prevention | Operational resilience |

### Non-Goals (explicitly out of scope)
| # | Non-Goal | Reason |
|---|----------|--------|
| N1 | Persistence (surviving full cluster restart) | Focus is in-memory; adds significant complexity |
| N2 | Strong consistency as default | Inconsistent with a cache's availability-first purpose |
| N3 | Multi-datacenter replication | Too complex for this scope |
| N4 | Full ACID transactions | Not a database |
| N5 | Rich data structures (lists, sets, sorted sets) | Keep scope to K/V; can extend later |

---

## 3. High-Level Architecture

### 3.1 Components

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                               DCache Cluster                                     │
│                                                                                  │
│  ┌──────────────────┐                           ┌──────────────────┐            │
│  │      Node 1      │◄── internal gRPC :7070 ──►│      Node 2      │  ...       │
│  │                  │◄── gossip UDP    :7071 ──►│                  │            │
│  │  ┌────────────┐  │                           │  ┌────────────┐  │            │
│  │  │ Cache Store│  │                           │  │ Cache Store│  │            │
│  │  └────────────┘  │                           │  └────────────┘  │            │
│  │  ┌────────────┐  │                           │  ┌────────────┐  │            │
│  │  │  Gossip    │  │                           │  │  Gossip    │  │            │
│  │  │  Manager   │  │                           │  │  Manager   │  │            │
│  │  └────────────┘  │                           │  └────────────┘  │            │
│  │                  │                           │                  │            │
│  │  ┌────────────┐  │  Replicate, TransferKeys, │  ┌────────────┐  │            │
│  │  │ Internal   │  │  DeliverHint, Ping, Repair│  │ Internal   │  │            │
│  │  │ gRPC :7070 │◄─┼───────────────────────────┼─►│ gRPC :7070 │  │            │
│  │  └────────────┘  │      (nodes only)         │  └────────────┘  │            │
│  │                  │                           │                  │            │
│  │  ┌────────────┐  │  Get, Put, Delete,        │  ┌────────────┐  │            │
│  │  │ Client     │  │  GetBatch, CAS            │  │ Client     │  │            │
│  │  │ gRPC :8080 │  │  (client SDK calls this)  │  │ gRPC :8080 │  │            │
│  │  └────────────┘  │                           │  └────────────┘  │            │
│  │                  │                           │                  │            │
│  │  ┌────────────┐  │  /admin/* management      │  ┌────────────┐  │            │
│  │  │ Admin REST │  │  (operators / dashboards) │  │ Admin REST │  │            │
│  │  │    :9090   │  │                           │  │    :9090   │  │            │
│  │  └────────────┘  │                           │  └────────────┘  │            │
│  └──────────────────┘                           └──────────────────┘            │
│                                                                                  │
└──────────────────────────────────┬───────────────────────────────────────────────┘
                                   │  :8080 only (clients never see :7070 or :7071)
                      ┌────────────▼────────────┐
                      │     Java Client SDK     │
                      │  - Knows the ring       │
                      │  - Routes to right node │
                      │  - Auto-prefixes keys   │
                      │  - Retries + circuit    │
                      │    breaker built in     │
                      │  - Never sees :7070     │
                      └────────────┬────────────┘
                                   │
               ┌───────────────────┼───────────────────┐
               │                   │                   │
    ┌──────────▼──────┐  ┌─────────▼──────┐  ┌────────▼────────┐
    │  Microservice A │  │ Microservice B │  │ Microservice C  │
    └─────────────────┘  └───────────────┘  └─────────────────┘
```

### 3.2 Port contract

| Port | Protocol | Who uses it | What it carries |
|------|----------|-------------|-----------------|
| `:8080` | gRPC | Client SDK / microservices | `Get`, `Put`, `Delete`, `GetBatch`, `CAS`, `GetTopology` |
| `:7070` | gRPC | Other DCache nodes only | `Replicate`, `TransferKeys`, `DeliverHint`, `Ping`, `RepairKeys` |
| `:7071` | UDP | Other DCache nodes only | Gossip heartbeats and membership state |
| `:9090` | HTTP/REST | Operators / dashboards | `/admin/*` management endpoints |

Firewall rules (or k8s NetworkPolicy) block external access to `:7070` and `:7071`.
The internal protocol can evolve between node versions without breaking any client API.

### 3.3 What is a node?

A node is one running instance of the DCache Spring Boot application — one JVM process,
one Docker container, one Kubernetes pod. It holds a portion of all cached data plus
replicas of data owned by its neighbours. All nodes run the same JAR; there is no "master"
or "coordinator" node. Every node can serve any request for any key.

### 3.4 How microservices relate to nodes

```
  ┌─────────────────────────────────────────────────────────────┐
  │  These are the CALLERS. They use the cache, they don't own  │
  │  any part of it.                                            │
  │                                                             │
  │   Microservice A        Microservice B        Microservice C│
  │   (OrderService)        (UserService)         (RateLimit)   │
  └───────────┬─────────────────────┬──────────────────┬────────┘
              │                     │                  │
              │  each embeds the Java Client SDK       │
              └─────────────────────┴──────────────────┘
                                    │
                    SDK hashes the KEY to pick a node.
                    The calling service is irrelevant.
                                    │
              ┌─────────────────────▼──────────────────┐
              │                                        │
   ┌──────────▼─────┐   ┌────────────────┐   ┌────────▼───────┐
   │     Node 1     │   │     Node 2     │   │     Node 3     │
   │────────────────│   │────────────────│   │────────────────│
   │ "session:abc"  │   │ "user:100"     │   │ "user:42"      │
   │ "product:12"   │   │ "rate:1.2.3.4" │   │ "product:55"   │
   │ "user:77"      │   │ "session:xyz"  │   │ "order:9901"   │
   └────────────────┘   └────────────────┘   └────────────────┘

  Keys from ALL services are mixed across ALL nodes.
  No service owns a node. No node belongs to a service.
  A node stores key → bytes. It does not know or care which service wrote a key.
```

**Opacity**: A node never inspects or parses the value bytes. The meaning of the data
lives entirely in the calling service. This is a feature — the same cluster serves
50 services simultaneously with zero per-service configuration.

### 3.5 Coordinator routing: what happens when a request arrives at the wrong node?

The SDK knows the ring and usually routes correctly. But edge cases exist:

1. **Stale ring in SDK** — topology just changed, SDK hasn't caught up yet.
2. **Generic load balancer** — some deployments put a basic L4 LB in front of the cluster.

**Solution: proxy forwarding.** Every node can serve every request. If a request arrives
at a node that isn't the coordinator for that key, the node:

1. Looks up the correct coordinator in its own (fresher) ring
2. Forwards the request internally via `:7070` gRPC
3. Returns the response to the caller transparently

The caller never knows forwarding happened.

```
SDK (stale ring) ──GET "user:42"──► Node A (not the owner)
                                        │
                              Node A checks ring → owner is Node B
                                        │
                              Node A ──internal gRPC──► Node B
                                        │
                              Node B responds to Node A
                                        │
                              Node A responds to SDK
```

The forwarding node piggybacks the latest `ring_version` in the response header
so the SDK can detect staleness and fetch the updated topology.

### 3.6 How a request flows

**GET with EVENTUAL consistency:**
```
1. Client calls:  cache.get("user:42")
2. SDK prepends namespace:   key = "order-service:user:42"
3. SDK hashes key → ring position → coordinator is Node 2
4. SDK sends gRPC to Node 2:8080
5. Node 2 checks local store:
     - HIT  → return value immediately
     - MISS → return CacheMiss
6. SDK returns to caller. On miss, caller falls back to DB.
7. SDK latency: < 1ms (same datacenter)
```

**GET with STRONG consistency:**
```
1–4. Same as above.
5. Node 2 reads locally AND sends ReadForQuorum RPCs to Node 3, Node 1 via :7070.
6. Node 2 waits for quorum (2 of 3 replicas to respond).
7. If versions agree → return value.
   If versions disagree → return highest version, trigger async read-repair
   on the stale replica.
8. SDK latency: 1–5ms (quorum adds 1+ network round-trip)
```

**PUT flow:**
```
1. Client calls:  cache.put("user:42", data, ttl=300s)
2. SDK prepends namespace:   key = "order-service:user:42"
3. SDK hashes key → coordinator is Node 2
4. SDK sends gRPC to Node 2:8080
5. Node 2 assigns version = HLC(currentTimeMillis, counter, nodeId)
6. Node 2 writes to local store.
7. Node 2 fans out Replicate RPCs to Node 3, Node 1 via :7070.
8. EVENTUAL: Node 2 responds to SDK after local write (step 6). Replication is async.
   STRONG:   Node 2 waits for W=2 acks (itself + 1 replica) before responding.
9. If a replica is unreachable: hinted handoff (Section 13.1).
```

### 3.7 Why this architecture? (motivation behind every decision)

**Why not just one big machine with lots of RAM?**
One machine has a ceiling: max RAM, max throughput, single point of failure. Distributing
across N commodity machines gives unlimited horizontal scale and fault isolation.

**Why not just use Redis?**
In production: you would. Building it yourself proves you understand what Redis does under the
hood — hash-slot sharding, gossip-based cluster bus, leader-follower replication — from first principles.

**Why two separate gRPC ports (:7070 internal, :8080 client)?**
Security and independent evolution. Internal operations (Replicate, TransferKeys, DeliverHint)
are cluster machinery that must never be reachable by external callers. Separate ports allow
firewall rules, independent protocol versioning, and different TLS trust chains.

**Why gRPC instead of REST for the client API?**
For a cache, every microsecond matters. gRPC over HTTP/2 with Protobuf binary encoding is
3–10x smaller and significantly lower latency than JSON over HTTP/1.1. Type-safe generated
client code from a `.proto` schema eliminates serialization bugs.

**Why gossip for membership instead of a central coordinator (e.g. ZooKeeper)?**
A central coordinator is a single point of failure. Gossip is fully decentralized — every
node is equal, there is no master, and the protocol self-heals.

**Why consistent hashing instead of hash(key) % N?**
With `% N`, adding or removing one node remaps ~100% of keys → thundering herd.
Consistent hashing limits movement to ~1/N of keys on topology changes.

**Why replication factor 3?**
Minimum that tolerates 1 node failure while still forming a quorum (W=2, R_q=2, 2+2>3).

**Why tunable consistency instead of one model?**
Different operations have different correctness needs. A user profile tolerates 200ms of
staleness. A rate-limit counter cannot. Tunable consistency lets each caller choose.

---

## 4. Core Concepts

### 4.1 What is RPC / gRPC?

**RPC (Remote Procedure Call)** = calling a function on another machine as if it were local.

```java
// Without RPC — manual HTTP:
HttpResponse r = httpClient.post("http://node2:8080/get", body("{\"key\":\"user:42\"}"));
String value = r.body().get("value");

// With gRPC — looks like a local method call:
GetResponse r = stub.get(GetRequest.newBuilder().setKey("user:42").build());
String value = r.getValue();
```

**gRPC** is Google's RPC framework:
- **Protobuf** (binary format) → 3–10x smaller payloads than JSON
- **HTTP/2** → multiplexed, lower overhead connections
- **Code generation** → `.proto` schema generates Java classes automatically

### 4.2 What is Sharding?

A single machine has limited RAM (say, 16 GB). If your cache needs 100 GB, you need multiple
machines. Sharding = splitting data across N machines deterministically.

**Naive sharding** (bad): `node = hash(key) % N`
→ If N changes, almost every key remaps. All clients miss. Database gets slammed.

**Consistent hashing** (good): see Section 8.

### 4.3 What is Log Replication?

A node records every write to an append-only log:
```
[1] SET user:42 = "{name: Alice}" at t=1000
[2] DELETE session:99 at t=1001
[3] SET user:42 = "{name: Alice B.}" at t=1002
```

Replicas replay this log to catch up. This is how Raft and Postgres replication work.
We use simpler direct replication initially; Raft is a stretch goal.

### 4.4 What is Auto-Rebalancing?

When a node joins or leaves, keys need to move. Auto-rebalancing = the cluster automatically
determines which keys move where and does it without manual intervention or downtime.
Consistent hashing (Section 8) minimizes the amount of data that moves.

---

## 5. Data Model

### 5.1 CacheEntry

```
Key       → String (UTF-8, max 256 bytes including namespace prefix)
Value     → byte[] (arbitrary payload, max 1 MB)
Version   → int64  (hybrid logical clock: physical_ms << 16 | counter)
CreatedAt → epoch millis
ExpiresAt → epoch millis (0 = no expiry)
NodeId    → string (which node originally wrote this — tiebreaker for LWW)
```

```protobuf
message CacheEntry {
  string key        = 1;
  bytes  value      = 2;
  int64  version    = 3;
  int64  created_at = 4;
  int64  expires_at = 5;
  string node_id    = 6;
  bool   is_deleted = 7;  // true for tombstones (see Section 5.2)
}
```

**Why byte[] for value?** Opacity. The cache never inspects the payload. The client
serializes/deserializes. Works for any data type and keeps the server simple.

**Why hybrid logical clock (HLC) for version instead of wall-clock?**
Pure wall clocks have clock skew between machines. An HLC combines wall-clock time
with a logical counter to guarantee monotonically increasing versions even when clocks drift.
If `physical_time` is the same on two nodes, the counter breaks the tie. This is the approach
used by CockroachDB and TiKV.

### 5.2 Tombstones

When a key is deleted, we don't just remove it from the local store. We write a **tombstone**:

```
key        = "order-service:user:42"
value      = <empty>
version    = <new higher version>
is_deleted = true
expires_at = now + TOMBSTONE_TTL (default: 72 hours)
```

**Why?** Without tombstones, a delete on Node A is invisible to Node B. Node B still
has the old value. During anti-entropy or read-repair, Node B would "resurrect" the
deleted key back to Node A because B has a value and A doesn't.

Tombstones propagate through replication like normal writes. When all replicas have received
the tombstone, the key is truly gone. The tombstone itself is garbage-collected after its TTL.

This is the same approach Cassandra uses. It seems wasteful — keeping a record of something
you deleted — but it's the only correct way to propagate deletes in an eventually consistent
system without a global coordinator.

---

## 6. API Design

### 6.1 Client-facing gRPC API (port :8080)

```protobuf
syntax = "proto3";
package dcache.v1;

enum ConsistencyLevel {
  EVENTUAL    = 0;   // fast, may return slightly stale data
  STRONG      = 1;   // slower, guaranteed latest write via quorum
  WRITE_HEAVY = 2;   // slow writes (W=3), fast reads (R_q=1) — always fresh if all replicas wrote
}

service CacheService {
  rpc Get       (GetRequest)       returns (GetResponse);
  rpc Put       (PutRequest)       returns (PutResponse);
  rpc Delete    (DeleteRequest)    returns (DeleteResponse);
  rpc GetBatch  (GetBatchRequest)  returns (GetBatchResponse);
  rpc CAS       (CASRequest)       returns (CASResponse);      // compare-and-swap
  rpc GetTopology (TopologyRequest) returns (TopologyResponse); // ring discovery for SDK
}

// --- Get ---
message GetRequest {
  string key                   = 1;
  ConsistencyLevel consistency = 2;  // default: EVENTUAL
}
message GetResponse {
  bool   found        = 1;
  bytes  value        = 2;
  int64  version      = 3;
  int64  ring_version = 4;  // piggyback so SDK can detect ring staleness
}

// --- Put ---
message PutRequest {
  string key                   = 1;
  bytes  value                 = 2;
  int64  ttl_seconds           = 3;  // 0 = no expiry
  ConsistencyLevel consistency = 4;  // default: EVENTUAL
}
message PutResponse {
  int64 version      = 1;
  int64 ring_version = 2;
}

// --- Delete ---
message DeleteRequest {
  string key                   = 1;
  ConsistencyLevel consistency = 2;
}
message DeleteResponse {
  bool  deleted      = 1;
  int64 ring_version = 2;
}

// --- Batch Get ---
message GetBatchRequest {
  repeated string keys         = 1;
  ConsistencyLevel consistency = 2;
}
message GetBatchResponse {
  map<string, GetResponse> results = 1;
  int64 ring_version               = 2;
}

// --- Compare-And-Swap (atomic conditional write) ---
message CASRequest {
  string key              = 1;
  int64  expected_version = 2;  // must match current version, else rejected
  bytes  new_value        = 3;
  int64  ttl_seconds      = 4;
}
message CASResponse {
  bool  success         = 1;
  int64 current_version = 2;  // actual current version (useful on failure to retry)
  int64 ring_version    = 3;
}

// --- Topology (shared with internal service) ---
message TopologyRequest {}
message TopologyResponse {
  int64 ring_version              = 1;
  repeated NodeInfo nodes         = 2;
}
message NodeInfo {
  string node_id                   = 1;
  string address                   = 2;
  string state                     = 3;  // JOINING, ALIVE, SUSPECT, LEAVING, DRAINING, DEAD
  repeated int64 token_positions   = 4;  // vnode positions on the ring
}
```

**Why CAS?** Without it, two clients doing read-modify-write on the same key race each other.
CAS lets a client say "only write this if the version is still X." If another client wrote
in between, the CAS fails and the caller can retry. Essential for counters, locks,
and any read-modify-write pattern.

**Why is CAS implicitly STRONG?** CAS must always read the latest version to compare against.
A CAS against a stale version would silently succeed when it shouldn't. Therefore CAS
always performs a quorum read (R_q=2) and quorum write (W=2) regardless of any consistency
parameter. No `ConsistencyLevel` field is provided — it is always strongly consistent.

**Why ring_version in every response?** The SDK caches the ring topology. Piggybacking
the current ring version in every response lets the SDK detect staleness and fetch
the latest topology without periodic polling overhead.

### 6.2 Internal cluster gRPC API (port :7070)

```protobuf
syntax = "proto3";
package dcache.internal.v1;

service InternalService {
  // Replication
  rpc Replicate     (ReplicateRequest)     returns (ReplicateResponse);

  // Key transfer during rebalancing
  rpc TransferKeys  (stream TransferChunk) returns (TransferResponse);

  // Hinted handoff delivery
  rpc DeliverHint   (HintRequest)          returns (HintResponse);

  // Health check
  rpc Ping          (PingRequest)          returns (PongResponse);

  // Anti-entropy repair
  rpc GetKeyHashes  (HashRangeRequest)     returns (HashRangeResponse);
  rpc RepairKeys    (stream CacheEntry)    returns (RepairResponse);

  // Quorum reads (coordinator → replicas)
  rpc ReadForQuorum (QuorumReadRequest)    returns (QuorumReadResponse);
}

message ReplicateRequest {
  CacheEntry entry = 1;  // entry.is_deleted indicates tombstone
}
message ReplicateResponse {
  bool accepted = 1;
}

message TransferChunk {
  repeated CacheEntry entries = 1;  // streamed in batches of 1000
}
message TransferResponse {
  int64 keys_received = 1;
}

message HintRequest {
  string target_node = 1;
  CacheEntry entry   = 2;
}
message HintResponse {
  bool accepted = 1;
}

message PingRequest {
  string sender_node  = 1;
  int64  ring_version = 2;
}
message PongResponse {
  string responder_node = 1;
  int64  ring_version   = 2;
}

// TopologyRequest / TopologyResponse / NodeInfo defined in dcache.v1
// (shared between client-facing and internal services — see Section 6.1)

message HashRangeRequest {
  int64 range_start = 1;
  int64 range_end   = 2;
}
message HashRangeResponse {
  repeated KeyHash hashes = 1;
}
message KeyHash {
  string key     = 1;
  int64  version = 2;
  bytes  hash    = 3;  // xxHash of the value
}

message QuorumReadRequest {
  string key = 1;
}
message QuorumReadResponse {
  bool       found = 1;
  CacheEntry entry = 2;
}
```

### 6.3 HTTP Admin API (port :9090 — REST)

For operators and dashboards. Not for application clients.

| Method | Path | Description |
|--------|------|-------------|
| GET | `/admin/health` | Node health: UP / DEGRADED / DOWN |
| GET | `/admin/nodes` | List all nodes, states, token ranges |
| GET | `/admin/stats` | Memory, hit rate, evictions, replication lag |
| GET | `/admin/ring` | Full hash ring visualization |
| GET | `/admin/keys/{key}/info` | Which node owns this key, replicas, version |
| POST | `/admin/nodes/{id}/drain` | Temporary drain for rolling restart (DRAINING, no rebalance) |
| POST | `/admin/nodes/{id}/decommission` | Permanent removal: migrate keys then LEAVING → DEAD |
| POST | `/admin/rebalance` | Trigger manual rebalance |
| DELETE | `/admin/cache` | Flush entire cache (requires admin auth) |
| GET | `/admin/hotkeys` | Top-N most accessed keys in the last window |
| GET | `/admin/config` | Current runtime config |
| PUT | `/admin/config` | Update config without restart (e.g., eviction policy) |

---

## 7. Client SDK Design

The SDK is a Java library that microservices embed. It is critical infrastructure —
bad SDK design means every service using DCache inherits bad behaviour.

### 7.1 Key Namespacing (mandatory)

**Problem**: Two services using the same key string overwrite each other silently.
The node has no notion of "who wrote this."

**Solution**: The SDK auto-prefixes every key with a namespace, set once at initialization.

```java
DCache cache = DCache.builder()
    .namespace("order-service")           // REQUIRED — builder throws without this
    .seeds("dcache-1:8080", "dcache-2:8080")
    .build();

cache.put("user:42", data);
// wire key: "order-service:user:42"

cache.get("user:42");
// wire key: "order-service:user:42"
// SDK strips prefix before returning to caller — app never sees it
```

**Why mandatory?** Relying on developer discipline is a guarantee of production incidents.
The SDK enforces it structurally. No namespace → `IllegalStateException` at build time,
during development, not at 3 AM in production.

### 7.2 Ring Synchronization

**Bootstrap**: On startup, SDK calls `GetTopology` on any seed node. Gets the full ring
(all nodes, token positions, ring version).

**Keeping it fresh** — two mechanisms:

1. **Piggyback**: Every response includes `ring_version`. If SDK's version is lower,
   it fetches `GetTopology` from the responding node in the background.
2. **Background poll**: Every 30s, SDK calls `GetTopology` on a random node (safety net).

**During staleness**: Misrouted requests are proxy-forwarded by the receiving node
(Section 3.5). Correct but ~2x latency until the SDK refreshes.

### 7.3 Connection Pooling

One gRPC channel per node. Channels created lazily on first request and cached.
When a node leaves the ring, its channel is closed after a 30s grace period.

```yaml
dcache:
  sdk:
    max-connections-per-node: 4       # gRPC HTTP/2 multiplexes, few needed
    idle-timeout: 300s
    connect-timeout: 2s
    request-timeout: 500ms
```

### 7.4 Retry Policy and Circuit Breaker

**Retries**: On transient gRPC errors (UNAVAILABLE, DEADLINE_EXCEEDED), SDK retries up to
2 times with exponential backoff (100ms, 200ms). Retries go to a **different replica**,
not the same node — avoids hammering a sick node.

**Circuit breaker**: If a node fails > 5 consecutive RPCs, the circuit opens and the SDK
stops sending traffic to that node. It sends a single probe every 10s to check recovery.

```
CLOSED ──(5 failures)──► OPEN ──(probe after 10s)──► HALF_OPEN
                                                          │
                                            success → CLOSED
                                            failure → OPEN
```

### 7.5 Batch Operations Across Nodes

`GetBatch(["user:42", "product:7", "session:abc"])` may target 3 nodes. The SDK:
1. Groups keys by coordinator node (via ring lookup)
2. Sends parallel gRPC requests to each node
3. Merges results and returns to caller as a single map

Transparent to the app — one call, internally fan-out.

---

## 8. Sharding — Consistent Hashing

### 8.1 The Consistent Hash Ring

A circle with positions 0 to 2⁶⁴−1 (~18.4 quintillion slots):

```
                    0
                  /   \
                 /     \
               ●Node A●
             /            \
         ●Node C          Node B●
             \            /
               \          /
              2⁶⁴/2
```

**How it works:**
1. Each node hashed to a position: `pos = hash(nodeId)` (64-bit, MurmurHash3)
2. Each key hashed to a position: `pos = hash(key)` (64-bit)
3. Key stored on **first node clockwise** from key's position

```
"user:42" → hash → position X → first clockwise is Node B → stored on Node B
```

**Why brilliant for topology changes:**
- Add node → only ~1/N of keys move
- Remove node → only that node's keys move to next node
- No thundering herd

### 8.2 Virtual Nodes (vnodes)

**Problem**: Raw hashing gives uneven distribution. One node might own 90% of the ring.

**Solution**: Each physical node gets V=150 virtual positions:

```
Node A vnodes: hash("NodeA#0"), hash("NodeA#1"), ..., hash("NodeA#149")
Node B vnodes: hash("NodeB#0"), hash("NodeB#1"), ..., hash("NodeB#149")
```

3 physical nodes × 150 vnodes = 450 uniformly distributed ring positions.

### 8.3 Implementation Sketch

```java
public class ConsistentHashRing {
    private static final int VIRTUAL_NODES = 150;
    private final TreeMap<Long, String> ring = new TreeMap<>();
    private final Map<String, List<Long>> nodePositions = new HashMap<>();

    public void addNode(String nodeId) {
        List<Long> positions = new ArrayList<>();
        for (int i = 0; i < VIRTUAL_NODES; i++) {
            long pos = hash(nodeId + "#" + i);
            ring.put(pos, nodeId);
            positions.add(pos);
        }
        nodePositions.put(nodeId, positions);
    }

    public void removeNode(String nodeId) {
        for (long pos : nodePositions.remove(nodeId)) {
            ring.remove(pos);
        }
    }

    /** Returns [primary, replica2, replica3] for a key. */
    public List<String> getNodes(String key, int replicationFactor) {
        long pos = hash(key);
        List<String> result = new ArrayList<>();
        Map.Entry<Long, String> entry = ring.ceilingEntry(pos);
        if (entry == null) entry = ring.firstEntry(); // wrap around

        Iterator<Map.Entry<Long, String>> it =
            ring.tailMap(entry.getKey()).entrySet().iterator();

        while (result.size() < replicationFactor) {
            if (!it.hasNext()) it = ring.entrySet().iterator();
            String nodeId = it.next().getValue();
            if (!result.contains(nodeId)) result.add(nodeId); // skip same-node vnodes
        }
        return result;
    }

    private long hash(String input) {
        return MurmurHash3.hash64(input.getBytes());
    }
}
```

### 8.4 Auto-Rebalancing on Node Join/Leave

**Node D joins:**
1. Gossip spreads news → all nodes recompute ring → ring version increments
2. For each of Node D's 150 vnodes, the existing node that previously owned that range
   detects which of its keys now fall in Node D's new range
3. Each affected node streams those keys to Node D via `TransferKeys` (batches of 1000)
4. On receipt confirmation, the sending node deletes the transferred keys
5. Node D transitions JOINING → ALIVE

**During rebalancing**: Both old and new owners serve reads for migrating keys.
Writes go to new owner. Zero downtime.

**Concurrency limit**: Max 4 concurrent key-migration streams per node.
Prevents rebalancing from starving client request bandwidth.

---

## 9. Replication

### 9.1 Why replicate?

If "user:42" only lives on Node B and it crashes, that data is gone.
R=3 means three nodes hold copies:

```
"user:42" → primary: Node B, replica 2: Node C, replica 3: Node A
            (consecutive clockwise on ring, skipping same-physical-node vnodes)
```

### 9.2 Write Path — Detail

```
Client PUT "user:42"
    │
    ▼
Node B (coordinator)
    ├── 1. Assign version via HLC
    ├── 2. Write to local store
    ├── 3. Fan out Replicate RPC to Node C, Node A via :7070
    │       ├── Node C: store locally, ACK
    │       └── Node A: store locally, ACK
    │
    ├── EVENTUAL (W=1): respond after step 2 (local write only)
    └── STRONG   (W=2): respond after step 2 + 1 replica ACK
```

### 9.3 Read Path — Eventual (R_q=1)

```
Coordinator → read local store → return immediately
```
Zero replica hops. Fastest. May return stale data.

### 9.4 Read Path — Strong (R_q=2)

```
Coordinator
    ├── Read local: version=5
    ├── ReadForQuorum → Node C: version=5     ← agrees
    └── ReadForQuorum → Node A: version=4     ← stale
    │
    Quorum (2 of 3) → return version=5
    Async: read-repair Node A to version=5
```

### 9.5 Replication is async by default

In EVENTUAL mode, the coordinator doesn't wait for replica ACKs:
- A write can succeed client-side but fail to replicate (if coordinator then crashes)
- Typical replication lag: < 10ms in healthy cluster
- Anti-entropy (Section 17) catches any drift

---

## 10. Consistency Model — Tunable

### 10.1 CAP Theorem

Distributed systems can guarantee at most 2 of 3: **C**onsistency, **A**vailability,
**P**artition tolerance. Partitions always happen → you choose C or A.
DCache gives the choice to the client, per request.

### 10.2 Quorum Math

With R=3:

| Mode | W | R_q | W + R_q > R? | Behaviour |
|------|---|-----|--------------|-----------|
| EVENTUAL | 1 | 1 | 2 ≤ 3 → no | Fast. Stale reads possible. |
| STRONG | 2 | 2 | 4 > 3 → yes | Slower. Always fresh. |
| WRITE_HEAVY | 3 | 1 | 4 > 3 → yes | Slow writes, fast reads. |

### 10.3 Conflict Resolution — Last Write Wins (LWW)

Two concurrent writes to the same key → highest version wins.
Version is HLC: `physical_ms << 16 | counter`. If versions tie, higher `node_id` wins.

**Known limitation**: LWW can silently drop a write with near-identical timestamps.
Acceptable for a cache — the value refreshes from the DB on the next miss.
For stronger guarantees, use the CAS operation.

---

## 11. Cluster Membership — Gossip Protocol

### 11.1 How Gossip Works

Every 1 second, each node picks 2–3 random peers and exchanges its membership list via UDP:

```
Node A → Node B:
   "Node A: ALIVE, heartbeat=1000
    Node B: ALIVE, heartbeat=998
    Node C: ALIVE, heartbeat=997
    Node D: no heartbeat for 10s → SUSPECT"

Node B merges: keep the higher heartbeat for each node.
```

Propagation to all N nodes: O(log N) seconds. No central coordinator needed.

### 11.2 Node States

```
JOINING  → bootstrapping, receiving key transfers
ALIVE    → healthy, serving traffic
SUSPECT  → no heartbeat for > 10s
DEAD     → SUSPECT for > 30s (i.e. 40s total since last heartbeat), keys rebalanced away
LEAVING  → graceful shutdown, draining keys away permanently
DRAINING → temporary drain for rolling restart (no rebalance triggered)
```

### 11.3 Node failure flow

1. Gossip → SUSPECT (10s no heartbeat) → DEAD (30s more in SUSPECT = 40s total)
2. Dead node removed from ring → ring version increments
3. Replica nodes promote secondary copies to primary
4. New replicas created to restore R=3
5. SDKs discover new ring via piggyback or poll

### 11.4 Seed Nodes

New nodes contact a seed to bootstrap. Seeds are not special — just well-known addresses.

```yaml
dcache:
  cluster:
    node-id: node-4
    grpc-port: 7070
    client-port: 8080
    gossip-port: 7071
    seeds:
      - node-1:7071
      - node-2:7071
```

---

## 12. Eviction & TTL

### 12.1 TTL (Time-To-Live)

**Two-phase expiry (same as Redis):**
1. **Lazy**: On every read, check `expiresAt`. If expired → delete, return miss.
2. **Active**: Background thread every 500ms samples 20% of keyspace, deletes expired.

**TTL and replicas**: All replicas share the same `expiresAt`. Each independently checks TTL.
A key expiring on one replica doesn't need to notify others.

### 12.2 Eviction Policies (when memory is full)

| Policy | Mechanism | Best for |
|--------|-----------|----------|
| **LRU** (default) | Evict least recently accessed key | General purpose |
| **LFU** | Evict least frequently accessed key | Skewed workloads |
| **RANDOM** | Evict random key | Simplest, surprisingly effective |
| **NO_EVICTION** | Reject new writes | When silent data loss is unacceptable |

**Implementation**: LRU uses `ConcurrentLinkedHashMap` (O(1)). LFU uses frequency counter
with min-heap. Eviction triggers at configurable high-watermark (default: 85% max heap).

**Eviction is local-only**: Node B evicting a key does NOT tell replicas to evict.
Replicas keep their copies. A subsequent read may still hit a replica. This is correct —
eviction is a local memory pressure decision, not a logical delete. Use `Delete` for
logical removal.

---

## 13. Failure Handling

### 13.1 Hinted Handoff

When a replica is unreachable during write, the coordinator stores a "hint":

```
{
  "for_node":  "node-3",
  "entry":     { key: "user:42", value: ..., version: 5 },
  "created_at": 1709827200000,
  "expires_at": 1710086400000   // 72h
}
```

Hints are persisted to local disk (SSD) so they survive coordinator restarts.
When Node 3 recovers (gossip → ALIVE), the hint-holder delivers via `DeliverHint` RPC.

**Limits**: Max 10,000 hints per node or 100 MB on disk. Exceeded → oldest dropped.
Anti-entropy catches anything missed.

### 13.2 Failure Matrix

| Scenario | Detection | Response | Client impact |
|----------|-----------|----------|---------------|
| Node crash | Gossip SUSPECT→DEAD (40s) | Replicas promoted, rebalance | Minimal — quorum of surviving replicas |
| Node slow / GC | Heartbeat timeout | Marked SUSPECT; coordinator uses other replicas | Slight latency increase |
| Write to unreachable replica | gRPC error | Hinted handoff | None if W quorum met |
| Network partition | Quorum unreachable | STRONG: error. EVENTUAL: serve local. | STRONG errors; EVENTUAL unaffected |
| Split brain | Two sub-clusters | Quorum prevents writes without majority | EVENTUAL writes may diverge → LWW resolves on heal |
| Coordinator crash mid-write | SDK gRPC error | SDK retries on different replica | ~100–200ms extra |
| All replicas down | No available node | Return error | Client falls back to DB (correct cache behaviour) |

### 13.3 What DCache does NOT guarantee

1. **Durability**: All R replicas crash simultaneously → data lost. Acceptable — DB is source of truth.
2. **Perfect consistency under partition**: EVENTUAL mode may serve stale data briefly. LWW resolves on heal.

---

## 14. Hot Keys & Cache Stampede

These are the two most common production problems with caches. An interviewer will ask about both.

### 14.1 Hot Key Problem

**What**: A single key (viral tweet, trending product) gets 100x normal traffic.
Since one key → one primary node, that node overloads while others sit idle.

**Detection**: Each node tracks per-key access counts using a Count-Min Sketch
(probabilistic frequency counter, ~2KB memory). Keys exceeding threshold (e.g., >1000 req/s)
are flagged as hot.

**Mitigation** (in priority order):

1. **Local read replicas**: When a key is flagged hot, coordinator tells all nodes to
   cache a local read-copy with short TTL (5–10s). Reads spread across entire cluster.
   Writes still go to primary and fan out.
   ```
   Normal:    all reads for "viral:tweet" → Node 3 only
   After hot: reads spread across Node 1, 2, 3, 4, 5 (all have a copy)
   ```

2. **Single-flight / request coalescing**: If 100 concurrent requests for the same key
   arrive at a node, only the first actually reads from store. The other 99 wait on
   a shared future and get the same result. Eliminates redundant work.

### 14.2 Cache Stampede (Thundering Herd on Miss)

**What**: Popular key expires. 1000 clients miss simultaneously. All hit the database.

```
T:       "popular:key" expires
T+1ms:   Client 1 → MISS → DB query
T+1ms:   Client 2 → MISS → DB query
...
T+1ms:   Client 1000 → MISS → DB query    ← DB melts
```

**Mitigation:**

1. **Probabilistic Early Expiry (PER)**: Each read randomly decides to refresh slightly
   before actual expiry:
   ```
   shouldRefresh = (now - expiresAt) >= delta * BETA * ln(random())
   ```
   Where `delta` is the estimated recomputation time (DB fetch latency),
   `BETA` is a tuning constant (default 1.0), and `ln(random())` is always ≤ 0,
   making the right side ≤ 0 so the condition can fire *before* `expiresAt`.
   ~1 client refreshes a few seconds early. By the time real expiry hits, cache is warm.
   Proven technique: "Optimal Probabilistic Cache Stampede Prevention" (Vattani et al.).

2. **Lease on miss**: First client to miss gets a 5s lease (distributed lock on the key).
   Other clients wait or get a stale value until the lease-holder refreshes the cache.
   ```
   Client 1: MISS → acquire lease → query DB → PUT → release
   Client 2: MISS → lease held by 1 → WAIT → get Client 1's result
   Client 3: MISS → lease held by 1 → WAIT → get Client 1's result
   ```
   Only one DB query. Lease has timeout (5s); if holder crashes, next client gets chance.

---

## 15. Security

### 15.1 Transport Encryption (TLS)

| Connection | Encryption |
|------------|-----------|
| Client → Node (:8080) | TLS 1.3 — clients trust cluster CA |
| Node → Node (:7070) | Mutual TLS (mTLS) — both sides present certs. Only legitimate nodes can join. |
| Gossip (:7071) | HMAC-signed messages using shared cluster secret |
| Admin (:9090) | TLS + Bearer token |

### 15.2 Authentication & Authorization

| Caller | Auth method | Allowed operations |
|--------|-------------|-------------------|
| Client SDK | API key in gRPC metadata | Get/Put/Delete within its namespace only |
| Other nodes | mTLS client cert | All internal RPCs |
| Admin | Bearer token | Admin REST endpoints |

**Namespace isolation**: Each API key is bound to a namespace. Server verifies the
key prefix matches. API key for `"orders"` cannot read `"users:"` keys.

### 15.3 Input Validation

| Field | Rule | Error on violation |
|-------|------|-------------------|
| Key length | ≤ 256 bytes (including namespace) | INVALID_ARGUMENT |
| Value size | ≤ 1 MB | INVALID_ARGUMENT |
| Key chars | UTF-8, no null bytes | INVALID_ARGUMENT |
| TTL | 0 (none) or 1s–30d | INVALID_ARGUMENT |
| Namespace | `^[a-z0-9-]{1,32}$` | INVALID_ARGUMENT |

---

## 16. Backpressure & Rate Limiting

### 16.1 Why?

A misbehaving client or traffic spike can overwhelm a node. Without backpressure,
the node accepts all requests, fills memory, and crashes — taking down every key it owns.

### 16.2 Server-Side

1. **Queue depth limit**: gRPC server max pending requests = 10,000. Beyond that → `RESOURCE_EXHAUSTED`.
2. **Memory admission control**: Heap > 90% → reject PUTs (still serve GETs/DELETEs), aggressive eviction.
3. **Per-client rate limit**: Optional token bucket per API key (e.g., 10,000 ops/s per key).

### 16.3 Client-Side

SDK respects backpressure:
- `RESOURCE_EXHAUSTED` → exponential backoff, retry on different node
- Sustained failures → circuit breaker opens
- Max 2 retries, then fail to caller. Never retry forever.

### 16.4 Replication Backpressure

- Max 4 concurrent TransferKeys streams per node
- Max 10,000 Replicate RPCs/s outbound per node
- If replicas lag, coordinator does NOT slow down client writes (in EVENTUAL mode).
  Anti-entropy catches up later.

---

## 17. Anti-Entropy & Replica Repair

### 17.1 Why?

Even with replication and hinted handoff, replicas can silently drift:
- Hint expired before delivery (node down > 72h)
- Replica evicted a key due to memory pressure
- Bug in replication logic

### 17.2 Merkle Trees

Each node maintains a Merkle tree over its key-value store:
- Leaves = hash(key + version)
- Internal nodes = hash(children)
- Root = single hash summarizing the entire dataset

**Comparison**: Every 5 minutes, a node picks a replica peer and compares roots.
If roots match → done. If not → compare subtrees → narrow to differing keys → repair.

```
Node A root: abc123   vs   Node B root: abc123  → match, nothing to do
Node A root: abc123   vs   Node C root: xyz789  → differ!
  → compare subtrees → find 3 diverged keys → transfer only those 3
```

O(log N) hashes transferred to find diffs among millions of keys.

### 17.3 Read Repair

During STRONG reads, if coordinator detects a stale replica, it asynchronously sends the
correct value. Opportunistic repair on every quorum read — free and catches drift early.

---

## 18. Rolling Upgrades

### 18.1 Procedure

1. Mark node DRAINING via `/admin/nodes/{id}/drain`
   (DRAINING — not LEAVING — so the cluster does **not** rebalance keys away)
2. Node stops accepting new client requests (returns UNAVAILABLE)
3. SDK routes around it; reads served by the other 2 replicas
4. Node finishes in-flight requests (30s grace)
5. Stop old process → start new process with same `node-id` and token positions
6. New process → JOINING → contacts seeds → gets ring → no keys need to move (same tokens)
   Data is still in the other replicas, and this node rebuilds its owned data via anti-entropy
7. Node → ALIVE → SDKs pick it up via ring version bump
8. Repeat for next node (one at a time to maintain quorum)

**Why DRAINING instead of LEAVING?** LEAVING tells the cluster this node is gone permanently,
triggering full key migration to a new replica. For a rolling restart, the node returns
within seconds with the same tokens — migration would be wasted work. DRAINING simply
stops client traffic without triggering rebalance.

**Protocol compatibility**: Internal proto is versioned. N and N-1 coexist. Protobuf's
additive compatibility: keep old fields, add new ones.

### 18.2 Canary Deployment

Deploy new version to 1 node first. Monitor error rates and latency for 10 min.
Healthy → proceed. Not → rollback that one node.

---

## 19. Capacity Planning

### 19.1 Memory Estimation

```
Per-entry:
  Key:       ~40 bytes avg (with namespace)
  Value:     ~500 bytes avg (app-dependent)
  Metadata:  8 (version) + 8 (created) + 8 (expires) + 16 (nodeId) = 40 bytes
  Java obj:  ~64 bytes (object header, HashMap entry, pointers)
  Total:     ~644 bytes per entry

With R=3:
  10M unique keys × 644B × 3 replicas = ~19.3 GB total stored across cluster
  5 nodes → ~3.9 GB raw data per node
  + 20% JVM overhead (GC metadata, object alignment) ≈ 4.6 GB effective
  → 8 GB heap recommended (target ≤ 60% utilization for ZGC headroom)
```

### 19.2 Scaling Signals

| Signal | Threshold | Action |
|--------|-----------|--------|
| Heap usage | > 75% sustained 10 min | Add node |
| p99 latency | > 5ms sustained 5 min | Investigate — likely GC or hot key |
| CPU | > 70% sustained | Add node |
| Eviction rate | > 1000/s | Memory pressure — add node or increase TTL |
| Hit rate | < 80% | More memory or longer TTLs needed |

### 19.3 Hardware per Node

| Resource | Minimum | Recommended |
|----------|---------|-------------|
| CPU | 2 cores | 4 cores |
| RAM | 4 GB | 8–16 GB |
| Network | 1 Gbps | 10 Gbps |
| Disk | Not needed | 10 GB SSD (hints, logs) |
| JVM | Java 21 + ZGC | Same |

---

## 20. Observability

### 20.1 Metrics (Prometheus + Micrometer)

| Metric | Type | Description |
|--------|------|-------------|
| `dcache_ops_total{op, result}` | Counter | Ops by type and result (hit/miss/error) |
| `dcache_op_latency_seconds{op}` | Histogram | p50/p95/p99 per operation |
| `dcache_evictions_total{reason}` | Counter | By reason: ttl, lru, lfu, memory_pressure |
| `dcache_memory_bytes{state}` | Gauge | used / free / max |
| `dcache_keys_total` | Gauge | Keys on this node (including replicas) |
| `dcache_replication_lag_ms` | Histogram | Coordinator write → replica ack |
| `dcache_cluster_nodes{state}` | Gauge | alive / suspect / dead / joining / leaving / draining |
| `dcache_hints_pending` | Gauge | Hints awaiting delivery |
| `dcache_backpressure_active` | Gauge | 1 if rejecting writes |
| `dcache_hot_keys_detected` | Counter | Keys flagged hot |
| `dcache_stampede_prevented` | Counter | Stampede mitigations triggered |
| `dcache_ring_version` | Gauge | Current ring version |
| `dcache_anti_entropy_repairs` | Counter | Keys repaired via Merkle comparison |
| `dcache_connections_active{type}` | Gauge | client / internal connections |
| `dcache_request_queue_depth` | Gauge | Pending gRPC requests |

### 20.2 Structured Logging

JSON log lines. Keys never logged — only key hashes.

```json
{
  "ts": "2026-03-07T10:00:00Z",
  "level": "INFO",
  "node": "node-2",
  "op": "PUT",
  "key_hash": "a3f...",
  "namespace": "order-service",
  "consistency": "STRONG",
  "quorum_acks": 2,
  "latency_ms": 1.2,
  "forwarded": false,
  "trace_id": "abc123"
}
```

### 20.3 Distributed Tracing (OpenTelemetry)

```
GET user:42 (2.1ms)
  └── Local read node-2 (0.1ms)
  └── Quorum read → node-3 (1.8ms)
  └── Quorum read → node-1 (0.3ms)
  └── Read-repair → node-3 (async)
```

### 20.4 Alerts

| Alert | Condition | Severity |
|-------|-----------|----------|
| NodeDown | DEAD > 1 min | Critical |
| HighMemory | Heap > 85% for 5 min | Warning |
| HighLatency | p99 > 10ms for 2 min | Warning |
| ReplicationLag | > 1s for 1 min | Warning |
| LowHitRate | < 70% for 10 min | Info |
| BackpressureActive | Any node rejecting writes | Critical |
| SplitBrain | Gossip partition detected | Critical |

---

## 21. Tech Stack Summary

| Layer | Choice | Why |
|-------|--------|-----|
| Language | Java 21 | LTS, virtual threads for high concurrency |
| Framework | Spring Boot 4.0.3 | Familiar, Micrometer integration, virtual threads built-in |
| Client + internal API | gRPC (Protobuf) | Fast, typed, HTTP/2 multiplexing |
| Admin API | Spring MVC REST | Easy curl/Postman/Grafana integration |
| Hash function | MurmurHash3 | Fast, well-distributed, non-cryptographic |
| Data structures | ConcurrentHashMap + ConcurrentLinkedHashMap | O(1), thread-safe |
| Hot key detection | Count-Min Sketch | Fixed 2KB, O(1) update |
| Metrics | Micrometer → Prometheus | Industry standard |
| Tracing | OpenTelemetry → Jaeger | Industry standard |
| Containers | Docker + Docker Compose | Local multi-node testing |
| Orchestration | Kubernetes + Helm | Production deployment |
| CI/CD | GitHub Actions | Build → test → Docker push → deploy |
| Build | Maven | Familiar, reliable, widely documented |

---

## 22. Decisions Log

| # | Decision | Alternatives | Rationale |
|---|----------|-------------|-----------|
| D1 | Consistent hashing, V=150 vnodes | hash%N, range sharding | Min key movement on topology change |
| D2 | R=3 (replication factor) | R=2, R=5 | Min for quorum + 1-node fault tolerance |
| D3 | LWW with HLC | Vector clocks, Raft | Simple, sufficient for cache. Raft is stretch goal. |
| D4 | Gossip membership | ZooKeeper, etcd | No SPOF, decentralized |
| D5 | gRPC for all RPC | REST, raw TCP | Binary, typed, HTTP/2, codegen |
| D6 | Two gRPC ports | Single port + auth | Security boundary, independent evolution |
| D7 | SDK auto-prefix namespace | Caller convention | Eliminates collision by design |
| D8 | Proxy forwarding | Client redirect | 1 fewer round trip, transparent |
| D9 | Tombstones, 72h TTL | Immediate delete | Correct delete propagation in EC |
| D10 | PER for stampede | Locks only | Low complexity, proven (Vattani et al.) |
| D11 | Backpressure at 90% heap | No admission control | Prevents OOM, graceful degradation |
| D12 | Merkle trees for anti-entropy | Full key scan | O(log N) diff cost |
| D13 | LRU default eviction | LFU, FIFO | Best general-purpose; LFU configurable |
| D14 | Eager rebalancing, max 4 streams | Lazy on-access | Correct immediately, bounded cost |
| D15 | Java 21 virtual threads | Thread pools, Go, Rust | Familiar, simplifies concurrency |
| D16 | ring_version in every response | Polling only | SDK discovers changes without extra RPCs |
| D17 | CAS operation | Put-only | Essential for read-modify-write patterns |
| D18 | Hinted handoff, 72h expiry | Anti-entropy only | Faster convergence for transient failures |
| D19 | Count-Min Sketch for hot keys | Per-key counters | Fixed memory, O(1), well-studied |
| D20 | Namespace-scoped API keys | Shared key | Tenant isolation, prevents cross-read |
| D21 | DRAINING state for rolling restarts | Reuse LEAVING | Avoids wasteful rebalance on temporary drain |
| D22 | CAS always STRONG | CAS with tunable consistency | Correctness requires latest version for compare |
| D23 | GetTopology on client port :8080 | Internal-only :7070 | SDK needs topology without access to internal port |
