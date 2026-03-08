# DCache — Implementation Plan

> **Target:** Novice Spring Boot developer (comfortable with CRUD, new to distributed systems).
> **Working pace:** ~4–6 hours/day of focused coding.
> **Total estimated duration:** 20–26 weeks.

---

## How to Use This Plan

- Each phase produces a **working, testable artifact**. Never spend weeks without something runnable.
- Write tests as you go — every phase lists what to test. Don't defer testing to the end.
- Commit at every milestone. If you break something, you can roll back.
- Phases are sequential — each builds on the last. Don't skip ahead.
- Time estimates assume you'll be learning concepts as you code. If you already know a topic, you'll be faster.

---

## Phase 0 — Prerequisites & Project Scaffold

**Goal:** Set up the repo, tooling, and learn the two technologies you'll use constantly (gRPC and Protobuf).

**Estimated time: 1 week**

### What to learn (before writing any DCache code)
1. **gRPC + Protobuf basics** — follow the official [grpc-java quickstart](https://grpc.io/docs/languages/java/quickstart/). Build a toy "hello world" service. Understand:
   - `.proto` files → generated Java classes
   - Unary RPC, server-streaming RPC, client-streaming RPC
   - Channel, Stub, ManagedChannel
   - Status codes (OK, NOT_FOUND, UNAVAILABLE, etc.)
2. **Maven basics** — you already know Maven, so just refresh on multi-module projects (`<modules>`) and the `protobuf-maven-plugin` for generating Java code from `.proto` files.
3. **`ConcurrentHashMap`** — read the Javadoc. Know the difference vs `HashMap`. Try `computeIfAbsent`, `compute`, `merge`.

### Project setup steps
1. Create a Maven project with Spring Boot 4.0.3 + Java 21 (use [start.spring.io](https://start.spring.io/))
2. Add dependencies — see the full list below in the "Dependencies" section
3. Create initial directory structure:
   ```
   dcache/
   ├── proto/                 # .proto files
   │   ├── cache_service.proto
   │   └── internal_service.proto
   ├── src/main/java/com/dcache/
   │   ├── store/             # in-memory data store
   │   ├── grpc/              # gRPC service implementations
   │   ├── cluster/           # ring, gossip, replication
   │   ├── config/            # Spring config / properties
   │   └── DcacheApplication.java
   ├── src/test/java/com/dcache/
   ├── pom.xml
   └── docker-compose.yml     # you'll use this from Phase 6 onward
   ```
4. Verify: `./mvnw spring-boot:run` starts cleanly, gRPC health check responds on `:8080`

### Definition of done
- [ ] Empty Spring Boot app starts with gRPC server on `:8080`
- [ ] A toy `Ping` RPC works end-to-end (request → response)
- [ ] You can explain what a `.proto` file compiles into

---

## Phase 1 — Single-Node In-Memory Store

**Goal:** Build the core data structure that holds cache entries. No networking yet — just a Java class with unit tests.

**Estimated time: 1.5 weeks**

### What to build

**`CacheEntry` record:**
```
CacheEntry(key, value, version, createdAt, expiresAt, nodeId, isDeleted)
```

**`CacheStore` class — the heart of the entire project:**
- Backed by `ConcurrentHashMap<String, CacheEntry>`
- Operations: `get(key)`, `put(key, value, ttlSeconds)`, `delete(key)`, `cas(key, expectedVersion, newValue, ttl)`
- On `get`: check `expiresAt`. If expired → remove it, return miss (lazy expiry).
- On `put`: generate version using HLC (see below), store entry.
- On `delete`: don't remove — write a tombstone with `is_deleted=true` and `expiresAt = now + 72h`.
- On `cas`: atomically read current version → if matches expected → write new value. Use `ConcurrentHashMap.compute()` for atomicity.

**`HybridLogicalClock` class:**

This is the versioning scheme. Every write gets a version from the HLC.

```
version = (physicalTimeMs << 16) | (counter & 0xFFFF)

On each tick:
  now = System.currentTimeMillis()
  if now > lastPhysical:
      lastPhysical = now
      counter = 0
  else:
      counter++
  return (lastPhysical << 16) | counter
```

Key property: always monotonically increasing, even if the wall clock goes backward.

### What to test
- Put then get returns the value
- Get on expired key returns miss (and entry is removed)
- Delete creates a tombstone (get returns miss, but internal map still has the entry)
- CAS succeeds when version matches, fails when it doesn't
- CAS on a non-existent key fails
- HLC always returns increasing values, even when called in a tight loop
- Concurrent puts on different keys don't interfere (run from multiple threads)

### Definition of done
- [ ] `CacheStore` passes all unit tests above
- [ ] `HybridLogicalClock` passes monotonicity test across 1M calls
- [ ] No gRPC yet — this is pure Java, no Spring needed

---

## Phase 2 — Client-Facing gRPC API (Single Node)

**Goal:** Expose the `CacheStore` over the network via gRPC. A client (even `grpcurl`) can `Put`/`Get`/`Delete`.

**Estimated time: 1.5 weeks**

### What to build

1. **Define `cache_service.proto`** — copy the proto from the design doc (Section 6.1). Start with only `Get`, `Put`, `Delete`. Leave out `GetBatch`, `CAS`, `GetTopology` for now.
2. **`CacheServiceImpl` (gRPC service):**
   - Receives `PutRequest` → calls `cacheStore.put(...)` → returns `PutResponse`
   - Receives `GetRequest` → calls `cacheStore.get(...)` → returns `GetResponse`
   - Receives `DeleteRequest` → calls `cacheStore.delete(...)` → returns `DeleteResponse`
   - Ignore the `consistency` field for now — everything is local.
3. **Input validation** — reject on:
   - Key empty or > 256 bytes
   - Value > 1 MB
   - TTL negative or > 30 days (2,592,000 seconds)
   - Return gRPC `INVALID_ARGUMENT` status
4. **Add `GetBatch`**: group of gets, return a map. Straightforward loop.
5. **Add `CAS`**: forward to `cacheStore.cas(...)`.

### How to test
- Use `grpcurl` or write a small Java client with a generated stub
- Put a key, get it back, delete it, get again (should be miss)
- Send invalid inputs, verify you get `INVALID_ARGUMENT`
- CAS: put a key, CAS with correct version (succeeds), CAS with wrong version (fails)

### Definition of done
- [ ] All 5 RPCs work via `grpcurl` / test client
- [ ] Invalid input returns proper gRPC error codes
- [ ] You can demo a full put → get → delete → get-miss cycle

---

## Phase 3 — TTL & Eviction

**Goal:** Keys expire automatically. When memory is full, the node evicts old entries instead of crashing.

**Estimated time: 2 weeks**

### 3A — Active TTL Expiry

Lazy expiry (check on read) is already done in Phase 1. Now add active expiry:

1. Schedule a background task (use `@Scheduled` or `ScheduledExecutorService`) that runs every 500ms.
2. Each run: sample a random subset of keys (~20% of the store). For each, check `expiresAt`. If expired, remove.
3. Also purge tombstones whose `expiresAt` has passed (tombstone GC).

```
Every 500ms:
  keys = store.keySet() sampled randomly (20%)
  for key in keys:
    entry = store.get(key)
    if entry != null AND entry.expiresAt > 0 AND now > entry.expiresAt:
      store.remove(key)
      metrics.increment("evictions", tag: "reason=ttl")
```

Why random sampling? Iterating the entire keyspace on every tick is too expensive for millions of keys. Sampling is O(sample_size), and over a few ticks, almost all expired keys are caught. Redis does the same thing.

### 3B — LRU Eviction

When memory is full, evict the least recently used key.

1. Replace the backing `ConcurrentHashMap` with a structure that tracks access order. Use Caffeine or implement using `ConcurrentLinkedHashMap` (from `com.googlecode.concurrentlinkedhashmap`). This is an O(1) concurrent LRU map.
2. Configure a max size (e.g., from `dcache.store.max-entries` property).
3. When an insert would exceed the limit, evict the LRU entry.
4. Add a config toggle for eviction policy — start with LRU only. LFU and RANDOM are stretch goals for later.

### 3C — Memory Pressure Detection

1. Track JVM heap usage: `Runtime.getRuntime().totalMemory() - freeMemory()`
2. At 85% heap: start evicting LRU entries aggressively (evict 100 at a time)
3. At 90% heap: reject new `Put` requests with `RESOURCE_EXHAUSTED`

### What to test
- Put a key with TTL=2s, wait 3s, get → miss
- Fill store to max capacity, put one more → oldest entry evicted
- Verify access updates recency (get a key, then fill to capacity — that key should survive)
- Memory pressure: mock high heap usage → puts rejected

### Definition of done
- [ ] Expired keys are cleaned up within ~1s of expiry
- [ ] LRU eviction works at max capacity
- [ ] Backpressure rejects writes at 90% heap
- [ ] Tombstones are garbage-collected after their TTL

---

## Phase 4 — Consistent Hash Ring

**Goal:** Determine which node owns which key. Pure algorithm — no networking yet. This is a standalone class with unit tests.

**Estimated time: 1.5 weeks**

### What to build

Implement `ConsistentHashRing` exactly as in the design doc (Section 8.3). Key decisions:
- `TreeMap<Long, String>` — the ring. Keys are hash positions, values are node IDs.
- 150 virtual nodes per physical node.
- Hash function: MurmurHash3 64-bit (use `com.google.common.hash.Hashing.murmur3_128()` from Guava, take the first 8 bytes as a long).

```
addNode(nodeId)       → insert 150 vnodes into TreeMap
removeNode(nodeId)    → remove all 150 vnodes
getNodes(key, R)      → hash key, walk clockwise, collect R distinct physical nodes
getRingVersion()      → incremented on every addNode / removeNode
```

### Critical edge cases to handle
- **Wrap-around:** when `ceilingEntry(pos)` returns null, wrap to `firstEntry()`
- **Skip duplicate physical nodes:** vnode N and vnode N+1 might belong to the same physical node — only count distinct nodes
- **Fewer nodes than R:** if the cluster has 2 nodes but R=3, `getNodes` should return only 2 (not loop forever)

### What to test
- Add 3 nodes → same key always maps to the same node
- Remove 1 node → only ~1/3 of keys remap (test with 10,000 random keys, count how many changed coordinator)
- Add 1 node to a 3-node ring → only ~1/4 of keys remap
- Distribution: with 3 nodes and 10,000 keys, each node should own roughly 3,333 ± 15%
- `getNodes("x", 3)` returns 3 distinct node IDs
- Ring version increments on add/remove

### Definition of done
- [ ] All edge case tests pass
- [ ] Distribution is within 15% of perfect balance with 3+ nodes
- [ ] Ring version is monotonically increasing

---

## Phase 5 — Cluster Membership (Gossip Protocol)

**Goal:** Nodes discover each other and detect failures. This is the hardest conceptual phase — take your time.

**Estimated time: 3 weeks**

### What to learn first
- Read the Wikipedia article on [Gossip protocol](https://en.wikipedia.org/wiki/Gossip_protocol)
- Understand: each node holds a membership list. Periodically, it picks a random peer and exchanges lists. After O(log N) rounds, everyone converges.

### What to build

**`NodeState` enum:** `JOINING`, `ALIVE`, `SUSPECT`, `DEAD`, `LEAVING`, `DRAINING`

**`MembershipEntry`:**
```
nodeId:     "node-1"
address:    "192.168.1.10:7070"
state:      ALIVE
heartbeat:  1042          // incremented every gossip round by the owning node
timestamp:  1709827200000 // when this entry was last updated locally
```

**`GossipManager` class:**

```
On startup:
  - Create own MembershipEntry with state=JOINING
  - Contact seed nodes, exchange membership lists
  - Transition to ALIVE

Every 1 second (scheduled task):
  - Increment own heartbeat
  - Pick 2 random peers from membership list
  - Send them your full membership list via UDP on :7071
  - Receive their list, merge:
      for each entry in received list:
        if received.heartbeat > local.heartbeat → update local copy
        (keep the higher heartbeat — it's fresher)

Failure detection:
  - On each merge, for every node in the list:
    if (now - entry.timestamp) > 10 seconds AND entry.state == ALIVE:
        mark SUSPECT
    if entry.state == SUSPECT AND (now - entry.timestamp) > 40 seconds:
        mark DEAD
```

**UDP transport:**

Use Java's `DatagramSocket`. Each gossip message is a serialized list of `MembershipEntry`. Use Protobuf or simple JSON for the wire format. Messages must be < 65KB (UDP limit), which is fine for clusters up to ~200 nodes.

**Integration with hash ring:**

When `GossipManager` detects a state change (node goes ALIVE, DEAD, LEAVING, etc.):
1. Update `ConsistentHashRing` — `addNode` or `removeNode`
2. Increment ring version
3. Fire an event (`RingChangedEvent`) that other components can listen to

### What to test
- Start 3 nodes (3 JVM processes on different ports locally). They should discover each other within 5 seconds.
- Kill one node (Ctrl+C). The other 2 should mark it SUSPECT within 10s, DEAD within 40s.
- Restart the killed node. It should rejoin and become ALIVE.
- Verify ring version increments on every membership change.
- Network test: write a test that simulates dropped UDP packets (just skip sending sometimes). Gossip should still converge, just slower.

### Definition of done
- [ ] 3 nodes self-discover via gossip
- [ ] Failure detection works within expected timeframes
- [ ] `ConsistentHashRing` updates automatically on membership changes
- [ ] Ring version is consistent across all nodes (eventually)

---

## Phase 6 — Multi-Node Setup & Docker Compose

**Goal:** Run a real 3-node cluster locally. This is where "distributed" becomes real.

**Estimated time: 1.5 weeks**

### What to build

1. **Externalize configuration** via Spring properties:
   ```yaml
   dcache:
     cluster:
       node-id: ${NODE_ID:node-1}
       client-port: ${CLIENT_PORT:8080}
       grpc-port: ${GRPC_PORT:7070}
       gossip-port: ${GOSSIP_PORT:7071}
       seeds: ${SEEDS:node-1:7071,node-2:7071}
   ```

2. **Dockerfile:**
   ```dockerfile
   FROM eclipse-temurin:21-jre
   COPY target/dcache.jar /app/dcache.jar
   ENTRYPOINT ["java", "-jar", "/app/dcache.jar"]
   ```

3. **docker-compose.yml** with 3 nodes:
   - Each node gets a unique `NODE_ID`, maps different host ports
   - All on the same Docker network so they can reach each other by container name
   - Seed nodes: node-1 and node-2
   - **Port conflict note:** You already have Postgres (:5432) and Redis (:6379) running
     on your Docker host. DCache uses ports 8080/7070/7071/9090 internally — no conflicts.
     However, when mapping host ports for 3 nodes, use offset ranges to keep it tidy:
     - Node 1: host 8081→8080, 7071→7070, 7081→7071, 9091→9090
     - Node 2: host 8082→8080, 7072→7070, 7082→7071, 9092→9090
     - Node 3: host 8083→8080, 7073→7070, 7083→7071, 9093→9090
   - Containers talk to each other via container name on the internal Docker network
     (not host ports), so the internal ports (8080, 7070, 7071) are used as-is.
     Host port mappings are only for you to reach the nodes from your machine for
     testing with `grpcurl` or `curl`.

4. **Internal gRPC server on :7070** — a second gRPC server bean. You'll need this for the `Ping` RPC first, then replication later. Just the skeleton for now:
   - `InternalServiceImpl` with `Ping` RPC only
   - Bind to `:7070`

5. **Smoke test the cluster:**
   - `docker compose up` → 3 nodes start, gossip discovers all 3
   - `grpcurl localhost:8081 dcache.v1.CacheService/Put` → put a key on node-1
   - `grpcurl localhost:8081 dcache.v1.CacheService/Get` → get it back
   - Key only exists on node-1 (no replication yet — that's next)

### Definition of done
- [ ] `docker compose up` boots a 3-node cluster
- [ ] Gossip shows all 3 nodes as ALIVE
- [ ] Client gRPC works on any node's :8080
- [ ] Internal gRPC `Ping` works between nodes on :7070

---

## Phase 7 — Request Routing & Proxy Forwarding

**Goal:** A request arriving at any node gets forwarded to the correct coordinator for that key.

**Estimated time: 2 weeks**

### What to build

When `CacheServiceImpl` receives a `Put` or `Get`:

```
key = request.getKey()
coordinator = ring.getNodes(key, 1).get(0)  // primary owner

if coordinator == myself:
    handle locally (existing code)
else:
    forward to coordinator via internal gRPC :7070
    return the coordinator's response to the client
```

1. **`InternalServiceImpl`** — add `InternalGet`, `InternalPut`, `InternalDelete` RPCs to the `:7070` proto. These are the same as client RPCs but on the internal port.
2. **`NodeClient`** — a class that holds gRPC stubs for each known peer node. When the ring changes, create/close channels as needed. Uses connection pooling (one channel per node).
3. **Ring version piggybacking** — every response includes `ring_version`. When forwarding, include the latest ring version from the forwarding node so the client SDK (later) can detect staleness.

### What to test
- Put key "a" to node-1. Key "a" hashes to node-2. Verify node-2 has it (query node-2 directly).
- Get key "a" from node-3. Node-3 should forward to node-2 and return the value.
- Delete via any node, get via any other node → miss.

### Definition of done
- [ ] Any key can be written/read from any node in the cluster
- [ ] Forwarding is transparent — client gets the correct response regardless of which node it hits
- [ ] `ring_version` is present in every response

---

## Phase 8 — Replication

**Goal:** Every key is stored on 3 nodes (R=3). If one node dies, the data survives.

**Estimated time: 2.5 weeks**

### What to build

1. **Write path change** — in the coordinator's `Put` handler:
   ```
   replicas = ring.getNodes(key, 3)  // [primary, replica2, replica3]
   primary = replicas[0]             // this is me (the coordinator)

   // Write locally
   store.put(key, value, ttl)

   // Fan out to other replicas asynchronously
   for each replica in replicas[1..2]:
       send Replicate RPC to replica via :7070
   ```

2. **`Replicate` RPC** on internal service:
   - Receives a `CacheEntry` → stores it locally
   - Uses `ConcurrentHashMap.merge()` to apply LWW: only accept if incoming `version > local version`

3. **Delete replication** — when coordinator deletes a key, it creates a tombstone and replicates the tombstone to the other replicas.

4. **Last-Write-Wins (LWW) conflict resolution:**
   ```
   On receiving a replicated entry:
     existing = store.get(key)
     if existing == null OR incoming.version > existing.version:
       store.put(key, incoming)
     else if incoming.version == existing.version:
       // tiebreaker: higher nodeId wins
       if incoming.nodeId > existing.nodeId:
         store.put(key, incoming)
   ```

### What to test
- Put key on node-1 → verify it exists on node-2 and node-3 (all 3 replicas)
- Kill node-2 → key still readable from node-1 and node-3
- Concurrent puts to same key on different nodes → highest version wins (LWW)
- Delete on one node → tombstone appears on all 3

### Definition of done
- [ ] Every put replicates to R=3 nodes
- [ ] Reads succeed even with 1 node down
- [ ] LWW correctly resolves conflicting writes
- [ ] Tombstones replicate correctly

---

## Phase 9 — Tunable Consistency (Quorum Reads & Writes)

**Goal:** Client can choose `EVENTUAL` (fast) or `STRONG` (correct) per request.

**Estimated time: 2 weeks**

### What to build

**EVENTUAL write (W=1):** Respond to client after local write. Replicate asynchronously. (This is what Phase 8 already does.)

**STRONG write (W=2):** Wait for 1 replica ACK before responding:
```
localWrite()
futures = sendReplicateToReplicas()
waitForAtLeast(1, futures, timeout=500ms)  // 1 ACK + local = W=2
respond to client
// remaining replicas still replicate async
```

**EVENTUAL read (R_q=1):** Read from local store only. (This is what Phase 2 does.)

**STRONG read (R_q=2):** Read from local + 1 replica, return highest version:
```
localEntry = store.get(key)
replicaEntry = sendReadForQuorum(replica, key)  // via :7070
result = pickHigherVersion(localEntry, replicaEntry)

if localEntry.version != replicaEntry.version:
    // read-repair: send correct value to the stale replica (async)
    asyncRepair(staleReplica, result)

return result
```

**`ReadForQuorum` RPC** — add to internal service. Receives a key, returns the local entry.

**Read repair** — when a quorum read finds a stale replica, asynchronously send the correct version to that replica via a `Replicate` RPC. This is "free" consistency repair — it happens on every strong read.

### What to test
- STRONG write: kill 2 of 3 replicas → write should fail (can't reach W=2)
- STRONG read: write a value, manually make one replica stale (different version) → quorum read returns correct value and triggers repair
- EVENTUAL read: one replica has v5, coordinator has v4 → returns v4 (stale, but correct for EVENTUAL)
- After read repair: the stale replica now has the correct version

### Definition of done
- [ ] `consistency=STRONG` on write waits for W=2
- [ ] `consistency=STRONG` on read queries 2 nodes, returns latest
- [ ] Read repair fires on version mismatch
- [ ] `consistency=EVENTUAL` still works as before (fast path)

---

## Phase 10 — Hinted Handoff

**Goal:** When a replica is down during a write, don't lose the data — store a hint and deliver it when the node recovers.

**Estimated time: 1.5 weeks**

### What to build

**`HintStore` class:**
- Persists hints to a local file or lightweight embedded store (a simple append-only file works, or SQLite)
- Each hint: `{ targetNodeId, CacheEntry, createdAt, expiresAt }`
- Max 10,000 hints or 100 MB — evict oldest beyond that
- Hints expire after 72 hours

**Write path change:**
```
On replication failure to replicaX:
  if replicaX is SUSPECT or DEAD:
    hintStore.save(hint for replicaX with the CacheEntry)
    log("Stored hint for {replicaX}, key={keyHash}")
```

**Hint delivery (background task):**
```
Every 5 seconds:
  for each node that is now ALIVE:
    hints = hintStore.getHintsFor(nodeId)
    for each hint:
      send DeliverHint RPC to that node via :7070
      on success: delete hint from store
      on failure: retry next cycle
```

**`DeliverHint` RPC** — on internal service. Receives a hint → applies LWW merge to local store.

### What to test
- Kill node-3. Write a key that should replicate to node-3. Verify hint is stored.
- Restart node-3. Verify hint is delivered and key appears on node-3.
- Write 10,001 hints → oldest is evicted.
- Hint older than 72h → not delivered, garbage collected.

### Definition of done
- [ ] Hints created when replica is unreachable
- [ ] Hints delivered on recovery
- [ ] Hint limits enforced
- [ ] Hint expiry works

---

## Phase 11 — Key Rebalancing

**Goal:** When a node joins or leaves, keys automatically migrate to their new owner.

**Estimated time: 2.5 weeks**

### What to build

**On `RingChangedEvent` (fired by gossip):**

```
newRing = recompute ring with new membership
for each key in my local store:
    newOwners = newRing.getNodes(key, 3)
    if I am NOT in newOwners:
        // I no longer own this key — transfer it
        targetNode = newOwners[0]  // primary
        add to transfer queue for targetNode
```

**`TransferKeys` streaming RPC:**
- Sender streams `CacheEntry` in batches of 1,000 to the new owner
- New owner applies each entry via LWW merge
- On completion: sender deletes the transferred keys from local store

**Throttling:**
- Max 4 concurrent `TransferKeys` streams outbound per node (use a `Semaphore(4)`)
- This prevents rebalancing from consuming all network bandwidth

**JOINING state:**
- New node starts as `JOINING`
- Other nodes detect it via gossip and begin streaming keys to it
- Once all transfers complete → new node sets itself `ALIVE`
- During JOINING: the new node can serve reads for keys it already received

### What to test
- 3-node cluster, add node-4. Verify ~25% of keys migrate to node-4.
- Remove node-3 (LEAVING). Verify all its keys migrate to remaining nodes.
- Kill a node mid-transfer → transferred keys are safe (already written), un-transferred keys still on source.
- Verify client reads work during rebalancing (both old and new owners can serve).

### Definition of done
- [ ] Adding a node triggers automatic key migration
- [ ] Removing a node distributes its keys
- [ ] Transfers are batched and throttled
- [ ] No data loss during rebalancing

---

## Phase 12 — Client SDK

**Goal:** A Java library that microservices embed. Handles routing, namespacing, retries, and circuit breaking.

**Estimated time: 2.5 weeks**

### What to build

This is a separate Maven module (e.g., `dcache-client-sdk`). Add it as a `<module>` in the parent POM.

**Builder + initialization:**
```java
DCache cache = DCache.builder()
    .namespace("order-service")    // required
    .seeds("node-1:8080", "node-2:8080")
    .build();
```

**Core SDK logic:**

1. **Namespace auto-prefix:** All methods prepend namespace. `cache.get("user:42")` → wire key is `"order-service:user:42"`. Strip prefix on response before returning to caller.

2. **Topology bootstrap:** On `build()`, call `GetTopology` on a seed node. Build local `ConsistentHashRing`.

3. **Request routing:** On `cache.get(key)` → hash the full namespaced key → ring tells you the coordinator → send gRPC to that node's `:8080`.

4. **Ring refresh:**
   - Every response includes `ring_version`. If it's higher than local → fetch `GetTopology` in background.
   - Background poll every 30s as a safety net.

5. **Connection pool:** One `ManagedChannel` per node. Lazy creation. Close after 30s grace when node leaves ring.

6. **Retry policy:**
   - On `UNAVAILABLE` or `DEADLINE_EXCEEDED`: retry up to 2 times
   - Exponential backoff: 100ms, 200ms
   - **Retry on a different replica**, not the same node

7. **Circuit breaker:**
   - Track consecutive failures per node
   - 5 failures → OPEN (stop sending)
   - After 10s → HALF_OPEN (send 1 probe)
   - Probe success → CLOSED. Failure → OPEN again.

8. **`GetBatch` fan-out:** Group keys by coordinator (via ring), send parallel requests, merge results.

### What to test
- SDK routes to the correct node (verify by checking which node actually stored the key)
- Namespace prefixing is invisible to the caller
- Kill a node → SDK retries on replica, succeeds
- Kill a node → after 5 fails, circuit opens → requests to other nodes still work
- `GetBatch` with keys on different nodes → all results returned

### Definition of done
- [ ] SDK correctly routes, retries, and circuit-breaks
- [ ] Namespace isolation is enforced (no namespace → build fails)
- [ ] Ring refresh works via piggyback and background poll
- [ ] Publishable as a separate JAR

---

## Phase 13 — Admin REST API & Basic Observability

**Goal:** Operators can inspect and manage the cluster. Metrics are exported for Prometheus.

**Estimated time: 2 weeks**

### What to build

**Spring MVC REST controller on `:9090`:**

Start with these endpoints (most are simple reads of in-memory state):

| Endpoint | What it returns |
|----------|-----------------|
| `GET /admin/health` | `{status: "UP"}` if this node is ALIVE |
| `GET /admin/nodes` | List of all nodes from gossip membership |
| `GET /admin/stats` | Key count, hit/miss counters, memory usage, uptime |
| `GET /admin/ring` | Ring version + mapping of nodes to token ranges |
| `GET /admin/hotkeys` | Top-10 most accessed keys (from Phase 15) — stub for now |
| `POST /admin/nodes/{id}/drain` | Set node to DRAINING state |
| `POST /admin/nodes/{id}/decommission` | Set node to LEAVING → triggers rebalance |
| `DELETE /admin/cache` | Flush all entries from this node's store |

**Metrics (Micrometer → Prometheus):**

Instrument the code you've already written:
- `dcache_ops_total{op=GET|PUT|DELETE, result=HIT|MISS|ERROR}` — counter in `CacheServiceImpl`
- `dcache_op_latency_seconds{op}` — timer wrapping each RPC handler
- `dcache_keys_total` — gauge reading `store.size()`
- `dcache_evictions_total{reason=ttl|lru|memory_pressure}` — counter in eviction code
- `dcache_memory_bytes{state=used|free|max}` — gauge from `Runtime`
- `dcache_cluster_nodes{state=alive|suspect|dead}` — gauge from gossip manager
- `dcache_hints_pending` — gauge from hint store
- `dcache_ring_version` — gauge

**Structured logging:**

Configure logback-spring.xml for JSON output. Log every RPC with: `op`, `key_hash` (NOT the key itself), `namespace`, `latency_ms`, `forwarded`, `consistency`.

### Definition of done
- [ ] Admin endpoints return accurate data
- [ ] `/actuator/prometheus` exports all metrics
- [ ] JSON logs include op, latency, key_hash, namespace
- [ ] Drain and decommission trigger correct state changes

---

## Phase 14 — Anti-Entropy with Merkle Trees

**Goal:** Detect and repair silent replica drift automatically.

**Estimated time: 2.5 weeks**

### What to learn first
- A Merkle tree is a binary tree of hashes. Leaves = hash of each key+version. Parents = hash of children. The root summarizes the entire dataset. Two nodes compare roots — if they match, data is identical. If not, walk down the tree to find exactly which keys differ. Total data transferred: O(log N) hashes to find the diff.

### What to build

**`MerkleTree` class:**

```
Build the tree over a key range:
  1. Sort all keys in the range
  2. Leaf[i] = hash(key + version) for each key
  3. Parent = hash(leftChild + rightChild)
  4. Root = single hash at the top

Tree depth = log2(numKeys), capped at 15 levels (32K leaves max).
If more keys than 32K leaves, group multiple keys into one leaf (hash of all their hashes).
```

Use xxHash or MurmurHash for speed.

**Anti-entropy background task (every 5 minutes):**

```
Pick a random key range that I own (based on my vnodes)
Pick a replica peer that also owns this range
Send my Merkle root for that range to the peer (GetKeyHashes RPC)
If roots match → done, no drift
If roots differ:
  Compare level by level (exchange subtree hashes)
  Identify differing leaf keys
  For each differing key:
    Compare versions → send the newer version to the stale node (RepairKeys RPC)
```

**Add RPCs to internal service:**
- `GetKeyHashes(range_start, range_end)` → returns list of `{key, version, hash}` for a range
- `RepairKeys(stream CacheEntry)` → applies LWW merge for each entry

### What to test
- Manually put a key on node-1, skip replication to node-2. After 5 min, anti-entropy repairs node-2.
- Corrupt a version on one replica → anti-entropy detects and fixes it.
- When all replicas are in sync → Merkle roots match, no repair needed (verify with logs/metrics).

### Definition of done
- [ ] Merkle tree builds correctly from key-value data
- [ ] Anti-entropy detects and repairs drifted replicas
- [ ] `dcache_anti_entropy_repairs` metric increments on repair
- [ ] No unnecessary data transfer when replicas are in sync

---

## Phase 15 — Hot Key Detection & Cache Stampede Prevention

**Goal:** Prevent a single hot key from overloading one node. Prevent thundering herd on cache miss.

**Estimated time: 2 weeks**

### 15A — Hot Key Detection (Count-Min Sketch)

A Count-Min Sketch is a probabilistic frequency counter. It uses a small fixed-size matrix (~2KB) and can answer "approximately how many times has key X been accessed?" in O(1).

1. Use a library: `com.clearspring:stream` has `CountMinSketch`, or implement your own (4 hash functions × 1024 counters).
2. On every `get` and `put`, increment the sketch for that key.
3. Every 10 seconds, check the top keys. If any exceeds 1,000 req/s, flag it as hot.
4. Hot key mitigation: broadcast to all nodes "cache a local read-copy of this key with TTL=10s". Reads now spread across the entire cluster instead of hammering one node.

### 15B — Cache Stampede Prevention (Probabilistic Early Expiry)

On every read of a key that has a TTL:
```
timeUntilExpiry = entry.expiresAt - now
delta = estimatedRefreshTime  // e.g., 200ms (configurable)
BETA = 1.0

if timeUntilExpiry < delta * BETA * -ln(random()):
    // This client should refresh early
    return MISS (even though the key is still valid)
```

Only ~1 client triggers the early refresh. By the time real expiry hits, the key is warm.

### 15C — Request Coalescing (Single-Flight)

If 100 concurrent gets for the same key arrive:
```
On get(key):
  if inflightRequests.containsKey(key):
      return inflightRequests.get(key).await()  // wait for the first request's result
  else:
      future = new CompletableFuture()
      inflightRequests.put(key, future)
      result = actualGet(key)
      future.complete(result)
      inflightRequests.remove(key)
      return result
```

Use `ConcurrentHashMap.computeIfAbsent` to make this safe.

### Definition of done
- [ ] Hot keys detected and logged
- [ ] Hot key reads spread across cluster
- [ ] PER triggers ~1 early refresh before expiry
- [ ] 100 concurrent gets for same key result in 1 actual read

---

## Phase 16 — Security

**Goal:** Encrypt traffic, authenticate clients, enforce namespace isolation.

**Estimated time: 2 weeks**

### What to build

1. **TLS on client port (:8080):**
   - Generate a self-signed CA, node cert, and client cert using `keytool` or `openssl`
   - Configure gRPC server with `SslContextBuilder` using the node cert
   - SDK connects with TLS, trusts the CA cert

2. **Mutual TLS (mTLS) on internal port (:7070):**
   - Both client and server present certs (only DCache nodes have valid certs)
   - A rogue process cannot join the cluster without a valid cert

3. **HMAC-signed gossip messages (:7071):**
   - Shared secret (configured via env variable) used to HMAC-sign each UDP gossip message
   - On receive: verify HMAC before processing. Drop invalid messages.

4. **API key authentication for client gRPC:**
   - Client sends API key in gRPC metadata (header)
   - gRPC interceptor extracts the key, looks up the bound namespace
   - Verify that the key prefix on every request matches the API key's namespace
   - Reject with `PERMISSION_DENIED` on mismatch

5. **Admin auth:**
   - Bearer token in `Authorization` header for REST endpoints on :9090
   - Spring Security filter or simple interceptor

### Definition of done
- [ ] Client ↔ node traffic is TLS encrypted
- [ ] Node ↔ node traffic uses mTLS
- [ ] Gossip messages rejected without valid HMAC
- [ ] API key enforces namespace isolation
- [ ] Admin endpoints require auth token

---

## Phase 17 — Backpressure & Rate Limiting

**Goal:** Protect nodes from being overwhelmed by misbehaving clients or traffic spikes.

**Estimated time: 1 week**

### What to build

1. **gRPC server max concurrent requests:** Configure with `ServerBuilder.maxConcurrentCallsPerConnection(1000)` and server-wide `maxInboundMessageSize(1 MB)`.

2. **Per-API-key rate limiting:** Token bucket per API key. Use Guava's `RateLimiter` or Bucket4j.
   - Default: 10,000 ops/s per API key
   - On exceed: return `RESOURCE_EXHAUSTED`

3. **Replication backpressure:**
   - Limit outbound `Replicate` RPCs to 10,000/s using a rate limiter
   - Limit `TransferKeys` streams to 4 concurrent per node (already done in Phase 11)

4. **SDK-side backpressure** (update SDK):
   - On `RESOURCE_EXHAUSTED`: backoff, retry on different node
   - Max 2 retries, then fail to caller

### Definition of done
- [ ] Excessive requests get `RESOURCE_EXHAUSTED`
- [ ] Rate limit is per API key
- [ ] Replication doesn't starve client traffic
- [ ] SDK handles backpressure gracefully

---

## Phase 18 — Rolling Upgrades & DRAINING State

**Goal:** Upgrade one node at a time without any downtime or data loss.

**Estimated time: 1 week**

### What to build

1. **`/admin/nodes/{id}/drain` endpoint** (from Phase 13) triggers `DRAINING` state:
   - Node stops accepting new client requests on :8080 (returns `UNAVAILABLE`)
   - Node finishes in-flight requests (30s grace period via `awaitTermination`)
   - Node does NOT trigger rebalance (keys stay on other replicas)

2. **SDK detects `UNAVAILABLE`** → stops routing to that node (circuit breaker handles this).

3. **Restart process:** Stop JVM → start new version with same `node-id` and token positions → node rejoins as `JOINING` → anti-entropy syncs any missed writes → becomes `ALIVE`.

4. **Write an upgrade script** (`rolling-upgrade.sh`):
   ```
   for each node:
     curl -X POST node:9090/admin/nodes/{id}/drain
     sleep 35s                    # grace period
     docker stop dcache-{id}
     docker start dcache-{id} with new image
     wait until node is ALIVE (poll /admin/health)
     sleep 60s                    # stabilization
   ```

### Definition of done
- [ ] Drain stops client traffic without triggering rebalance
- [ ] Restart with same node-id reuses token positions
- [ ] Full rolling upgrade across 3 nodes with zero downtime
- [ ] No keys lost during upgrade

---

## Phase 19 — Integration Testing & Chaos

**Goal:** Prove the system works under realistic conditions.

**Estimated time: 2 weeks**

### What to build

1. **Integration test suite** (use Testcontainers):
   - Spin up 3 DCache containers
   - Put 10,000 keys via SDK → verify all are readable
   - Kill 1 container → verify all keys still readable (quorum)
   - Restart killed container → verify hints delivered, anti-entropy repairs
   - Add 4th node → verify ~25% of keys migrate

2. **Load test** (use a simple Java program or k6 with gRPC plugin):
   - 10 threads, 100,000 ops each
   - Mix: 70% GET, 25% PUT, 5% DELETE
   - Measure p50, p95, p99 latency
   - Target: p99 < 5ms for EVENTUAL, p99 < 15ms for STRONG

3. **Chaos scenarios:**
   - Kill a node mid-write → verify no data corruption
   - Network partition (use `docker network disconnect`) → STRONG ops fail, EVENTUAL ops succeed
   - Rejoin after partition → LWW resolves diverged writes
   - Fill a node to eviction threshold → verify LRU eviction, backpressure

4. **SDK resilience test:**
   - Kill the node the SDK is routing to → SDK retries on different replica, succeeds
   - Kill 2 of 3 nodes → STRONG ops fail, EVENTUAL ops degrade gracefully

### Definition of done
- [ ] All integration tests pass in CI
- [ ] Load test meets latency targets
- [ ] System recovers from every chaos scenario
- [ ] No data corruption under any test

---

## Phase 20 — Polish & Production Hardening

**Goal:** Make it demo-ready and production-worthy.

**Estimated time: 1.5 weeks**

### What to do

1. **Distributed tracing (OpenTelemetry):**
   - Add `opentelemetry-javaagent` to Docker image
   - Configure export to Jaeger (add Jaeger to docker-compose)
   - Verify traces show full request path: SDK → coordinator → replicas

2. **Alerting rules** (Prometheus rules file):
   - Node down > 1 min → critical
   - p99 > 10ms for 2 min → warning
   - Heap > 85% for 5 min → warning
   - Backpressure active → critical

3. **Grafana dashboard** (JSON import):
   - Cluster overview: nodes, ring version, total keys
   - Per-node: latency histogram, ops/s, memory, hit rate
   - Replication: lag, hints pending, anti-entropy repairs

4. **README.md:**
   - Architecture diagram
   - Quick start (docker compose up, SDK example)
   - Configuration reference
   - How to run tests

5. **CI/CD (GitHub Actions):**
   - On push: `mvn verify` → unit tests → integration tests → Docker build → push to registry
   - On release tag: deploy to k8s (or document the Helm chart)

6. **Code cleanup:**
   - Javadoc on all public classes and methods
   - Remove dead code and TODOs
   - Consistent error handling and logging

### Definition of done
- [ ] Traces visible in Jaeger
- [ ] Grafana dashboard functional
- [ ] CI pipeline green
- [ ] README is clear and complete
- [ ] Code is clean enough to show in an interview

---

## Timeline Summary

| Phase | Description | Estimated Time | Cumulative |
|-------|-------------|---------------|------------|
| 0 | Prerequisites & scaffold | 1 week | 1 week |
| 1 | Single-node in-memory store | 1.5 weeks | 2.5 weeks |
| 2 | Client-facing gRPC API | 1.5 weeks | 4 weeks |
| 3 | TTL & eviction | 2 weeks | 6 weeks |
| 4 | Consistent hash ring | 1.5 weeks | 7.5 weeks |
| 5 | Gossip protocol & membership | 3 weeks | 10.5 weeks |
| 6 | Multi-node Docker setup | 1.5 weeks | 12 weeks |
| 7 | Request routing & proxy forwarding | 2 weeks | 14 weeks |
| 8 | Replication | 2.5 weeks | 16.5 weeks |
| 9 | Tunable consistency (quorum) | 2 weeks | 18.5 weeks |
| 10 | Hinted handoff | 1.5 weeks | 20 weeks |
| 11 | Key rebalancing | 2.5 weeks | 22.5 weeks |
| 12 | Client SDK | 2.5 weeks | 25 weeks |
| 13 | Admin REST API & observability | 2 weeks | 27 weeks |
| 14 | Anti-entropy (Merkle trees) | 2.5 weeks | 29.5 weeks |
| 15 | Hot keys & stampede prevention | 2 weeks | 31.5 weeks |
| 16 | Security | 2 weeks | 33.5 weeks |
| 17 | Backpressure & rate limiting | 1 week | 34.5 weeks |
| 18 | Rolling upgrades | 1 week | 35.5 weeks |
| 19 | Integration testing & chaos | 2 weeks | 37.5 weeks |
| 20 | Polish & production hardening | 1.5 weeks | 39 weeks |
| | **Buffer (expect things to take longer)** | **~15–20%** | **~45 weeks** |

**Realistic total: ~10–11 months** for a novice developer working 4–6 hours/day.

If you have more experience or time, phases 0–9 (a working distributed cache with tunable consistency) can be done in ~18 weeks and are the core of what an interviewer cares about. Phases 10–20 are what elevate it from "student project" to "industry-grade."

---

## What to Prioritize if Short on Time

If you want a demo-worthy project in ~5 months instead of 10, build phases 0–12 and skip to Phase 19 (testing). This gives you:

- Working distributed cache with consistent hashing ✓
- Replication with tunable consistency ✓
- Gossip-based cluster membership ✓
- Hinted handoff for failure tolerance ✓
- Key rebalancing on topology changes ✓
- Client SDK with routing and retries ✓
- Integration tests proving it works ✓

You can then discuss phases 13–18 in interviews as "designed but deprioritized" — having the design doc shows you understand the concepts even if you didn't implement every one.

---

## Known Gaps & Technical Debt

This section tracks confirmed bugs, missing features, and deferred work discovered during implementation. Update this as new gaps are found or existing ones are fixed.

---

### 🔴 Bugs (incorrect behavior)

**GAP-001: `CacheStore.put()` hardcodes `"node1"` as nodeId** ✅ FIXED 2026-03-08
- **File:** `src/main/java/com/carrera/dcache/store/CacheStore.java`
- **Problem:** Every `CacheEntry` is created with `nodeId = "node1"` regardless of which node is running. The actual node ID from `dcache.node.id` config is never injected into `CacheStore`.
- **Impact:** Anti-entropy sync (Phase 9) uses `nodeId` on entries to identify origin. All entries will appear to come from `"node1"`, making origin tracking useless.
- **Fix:** Inject `@Value("${dcache.node.id}")` into `CacheStore` and use it when constructing `CacheEntry`.

**GAP-002: `getBatch` has no routing**
- **File:** `src/main/java/com/carrera/dcache/grpc/CacheServiceImpl.java`
- **Problem:** `getBatch` iterates all requested keys and reads them from local store only. Keys owned by other nodes return `found: false` silently.
- **Impact:** `BatchGet` across a multi-node cluster returns incorrect results for keys not owned by the receiving node.
- **Fix:** For each key in the batch, check the ring and either read locally or forward to the owning node. Since keys may span multiple nodes, this requires grouping keys by owner and making parallel internal calls — more complex than single-key routing. Deferred until after replication is stable.

---

### 🟡 Reliability gaps (correct but fragile)

**GAP-003: No timeout on forwarded internal gRPC calls** ✅ FIXED 2026-03-08
- **File:** `src/main/java/com/carrera/dcache/cluster/NodeClient.java`, `CacheServiceImpl.java`
- **Problem:** When a request is forwarded to a peer node, there is no deadline set on the gRPC call. If the peer is down but gossip hasn't declared it DEAD yet (takes 10–40 seconds), the forwarding call blocks indefinitely and the client hangs.
- **Impact:** During the 10–40s window after a node dies but before gossip marks it DEAD, any request routed to that node will time out the client.
- **Fix:** Add `.withDeadlineAfter(2, TimeUnit.SECONDS)` to all stub calls in `CacheServiceImpl`. Return `UNAVAILABLE` to the client on timeout.

**GAP-004: `NodeClient.addNode()` does not reconnect on node restart** ✅ FIXED 2026-03-08
- **File:** `src/main/java/com/carrera/dcache/cluster/NodeClient.java`
- **Problem:** `addNode()` is a no-op if a stub already exists for a nodeId (`if (stubs.containsKey(nodeId)) return`). When a node restarts, gossip fires the "node restarted" path in `GossipManager.handleIncomingGossip()` which calls `nodeClient.addNode()` — but this is silently ignored. The old dead channel remains.
- **Impact:** After a node restarts, requests forwarded to it will fail until the channel is replaced.
- **Fix:** In `GossipManager.handleIncomingGossip()`, call `nodeClient.removeNode(id)` before `nodeClient.addNode(id, ...)` on the restart path (DEAD → ALIVE transition).

---

### 🔵 Deferred design decisions

**GAP-005: `ringVersion` is never broadcast**
- **File:** `src/main/java/com/carrera/dcache/cluster/ConsistentHashRing.java`
- **Problem:** Each node maintains a local `ringVersion` counter that increments on every topology change. This version is never included in gRPC responses or gossip messages, so nodes cannot detect when their ring view diverges from a peer's.
- **Impact:** During topology flux (node join/leave), two nodes may briefly disagree on key ownership with no way to detect it. Forwarded writes may land on the wrong node.
- **Planned fix:** Include `ring_version` in all gRPC responses (Phase 7 of implementation plan). Client SDK can detect staleness; coordinator can delay forwarding if versions diverge.

**GAP-006: `getBatch` routing complexity**
- See GAP-002. Full fix requires grouping keys by owner node, making parallel internal gRPC calls per node group, and merging results. Design this properly when implementing Phase 8 replication since the preference list logic is similar.

**GAP-007: No TLS on internal gRPC (port 7071)**
- **File:** `src/main/java/com/carrera/dcache/cluster/NodeClient.java`, `InternalGrpcServer.java`
- **Problem:** Internal node-to-node gRPC uses `usePlaintext()` — no encryption or mutual authentication.
- **Impact:** In a real deployment, any process on the Docker network can call internal RPCs directly, bypassing client-facing validation.
- **Planned fix:** Add mTLS with self-signed certs when hardening for production (Phase 18 of implementation plan).

**GAP-008: Replicated PUT generates independent versions on each node**
- **File:** `src/main/java/com/carrera/dcache/cluster/ReplicationCoordinator.java`
- **Problem:** Each node in the preference list calls `CacheStore.put()` independently, which generates its own HLC version via `clock.tick()`. This means the same key-value pair has a different version on each replica.
- **Impact:** On a quorum read (R=2), the "highest version" tiebreaker is arbitrary — it picks whichever node's HLC tick was higher, not necessarily the coordinator's. This is functionally correct (the value is the same on all replicas), but makes version tracking inconsistent across nodes. A client doing CAS after a read may see different versions depending on which R nodes respond.
- **Planned fix:** Have the coordinator generate the version once and pass it as a field in the InternalPut request. Requires adding a `version` field to `InternalPutRequest` proto and a new `putWithVersion(key, value, version, ttl)` method in `CacheStore` that accepts a pre-computed version. Deferred to avoid proto changes in Phase 8.

**GAP-009: `getPreferenceList` is not thread-safe with concurrent ring mutations**
- **File:** `src/main/java/com/carrera/dcache/cluster/ConsistentHashRing.java`
- **Problem:** `getPreferenceList` iterates the `TreeMap` using `tailMap` and then `entrySet`. If `addNode` or `removeNode` modifies the ring concurrently, the iterator may throw `ConcurrentModificationException` or return inconsistent results.
- **Impact:** During topology changes (gossip-driven node join/leave), concurrent reads and writes through the ring may fail with exceptions.
- **Planned fix:** Either wrap ring access in a `ReadWriteLock` (reads are frequent, writes are rare) or switch to a `ConcurrentSkipListMap`. Deferred because topology changes are infrequent in a stable cluster.

**GAP-010: Delete tombstones are not LWW-merged on replicas**
- **File:** `src/main/java/com/carrera/dcache/grpc/InternalCacheServiceImpl.java`
- **Problem:** When a coordinator replicates a delete, `InternalCacheServiceImpl.delete()` calls `cacheStore.delete()` blindly. This creates a new tombstone with a freshly ticked HLC version on the replica. If a later write arrives on the replica (concurrent with the delete replication), the tombstone could overwrite the newer write.
- **Impact:** In concurrent write+delete scenarios, data races on replicas can incorrectly resurrect or silently delete values that should survive.
- **Planned fix:** The coordinator should generate the tombstone version once and pass it in `InternalDeleteRequest` (add a `version` field), similar to the PUT fix in Phase 8. Replicas call `deleteIfOlderVersion(key, tombstoneVersion)` which atomically applies the tombstone only if `tombstoneVersion > existing.version`.

**GAP-011: CAS partial write — local success without quorum**
- **File:** `src/main/java/com/carrera/dcache/cluster/ReplicationCoordinator.java`
- **Problem:** When the coordinator's local CAS succeeds but replication to W-1 nodes times out or fails, `replicatedCAS` returns success to the client (logged as a warning). The local store has the new value, but W was not reached. A subsequent quorum read might not see the write if the coordinator is unreachable.
- **Impact:** The CAS atomicity guarantee is weakened — the client believes CAS succeeded, but the value may not survive a coordinator failure.
- **Planned fix:** Return failure to the client when CAS replication cannot reach W-1. Accept the partial local write as a data inconsistency that anti-entropy (Phase 14) will repair. This removes false success from the client's perspective at the cost of a client-visible failure on an already-committed local write.
