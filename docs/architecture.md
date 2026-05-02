# Arsitektur Sistem: Distributed Synchronization System

**NIM:** 11231089 | **Nama:** Rizky Irswanda Ramadhana

---

## 1. Gambaran Umum

Sistem terdiri dari empat subsistem terdistribusi yang berjalan secara independen namun saling berbagi infrastruktur Redis dan Docker network.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        Distributed Sync System                              │
│                                                                             │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐          │
│  │  Lock Manager     │  │  Queue System    │  │  Cache System    │          │
│  │  Raft Consensus  │  │  Consistent Hash │  │  MESI Protocol   │          │
│  │                  │  │                  │  │                  │          │
│  │  lock-node-1:8001│  │  queue-node-1:   │  │  cache-node-1:   │          │
│  │  lock-node-2:8002│  │  8011            │  │  8021            │          │
│  │  lock-node-3:8003│  │  queue-node-2:   │  │  cache-node-2:   │          │
│  └────────┬─────────┘  │  8012            │  │  8022            │          │
│           │            │  queue-node-3:   │  │  cache-node-3:   │          │
│  ┌────────▼─────────┐  │  8013            │  │  8023            │          │
│  │  PBFT Consensus  │  └────────┬─────────┘  └────────┬─────────┘          │
│  │  Byzantine FT    │           │                     │                    │
│  │  pbft-node-1:8031│           │                     │                    │
│  │  pbft-node-2:8032│           └──────────┬──────────┘                    │
│  │  pbft-node-3:8033│                      │                               │
│  │  pbft-node-4:8034│           ┌──────────▼──────────┐                    │
│  └──────────────────┘           │    Redis :6379       │                    │
│                                 │  Persistent State    │                    │
│                                 └─────────────────────┘                    │
│                                                                             │
│  ╔═══════════════════════════════════════════════════════════╗              │
│  ║                  dist-sync-net (Docker Bridge)           ║              │
│  ╚═══════════════════════════════════════════════════════════╝              │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Komponen Arsitektur

### 2.1 Base Node

Semua node di-extend dari `BaseNode` yang menyediakan:
- **aiohttp HTTP server** untuk komunikasi REST
- **Heartbeat loop** setiap 150ms
- **Structured JSON logging**
- **Prometheus-format metrics** di endpoint `/metrics`

```
BaseNode
├── GET  /health    → status node
├── GET  /metrics   → Prometheus metrics
└── POST /message   → terima pesan antar node (RPC)
```

### 2.2 Distributed Lock Manager (Raft)

```
State Machine:
  FOLLOWER ──(timeout)──► CANDIDATE ──(majority votes)──► LEADER
      ▲                        │                              │
      └────(higher term)───────┘◄───(discover higher term)───┘

Log Entry Format:
  {term: int, index: int, command: str, data: dict}

RPC:
  RequestVote(term, candidateId, lastLogIndex, lastLogTerm)
  AppendEntries(term, leaderId, prevLogIndex, prevLogTerm, entries[], leaderCommit)

Timing:
  Election timeout: 150–300ms (random)
  Heartbeat:        50ms
```

**Lock State Machine:**
```
ACQUIRE_REQUEST
      │
      ▼
  Can grant? ──No──► Wait queue ──timeout──► LOCK_TIMEOUT
      │
     Yes
      │
      ▼
  Raft Submit (command="acquire_lock")
      │
      ▼
  Quorum Commit
      │
      ▼
  Apply to in-memory state
      │
      ▼
  LOCK_GRANTED
```

### 2.3 Distributed Queue (Consistent Hashing)

```
Hash Ring (n=3 nodes, vnodes=150 per node):

         0
    ┌────┴────┐
   Q1       Q3
  /            \
 Q1             Q2
  \            /
   Q2       Q1
    └────┬────┘
        2^32

Message routing: SHA256(message_id) mod 2^32 → nearest node clockwise

Message Lifecycle:
  PUBLISH ──► PENDING ──► DELIVERED ──► ACKNOWLEDGED
                    │
                    └──(retry > max)──► DEAD_LETTER_QUEUE
```

**At-Least-Once Delivery:**
```
Producer ──POST /queue/publish──► Ring Node ──store──► Redis ZADD
Consumer ──POST /queue/consume──► ZRANGE + move to inflight
                                  ├── ACK within 30s ──► ACKNOWLEDGED
                                  └── No ACK ──────────► RE-QUEUE (max 3x)
                                                          └──────────────► DLQ
```

### 2.4 Cache Coherence (MESI Protocol)

```
Cache States:
  M (Modified)  = dirty, exclusive ownership, not in memory
  E (Exclusive) = clean, exclusive ownership, identical to memory
  S (Shared)    = clean, shared among multiple caches
  I (Invalid)   = stale/absent, must fetch

State Transition Diagram:
  
       Read hit
  ┌────────────────┐
  │    M ◄─────── Write hit (own)
  │    │
  │    │ BusRd (snooped) = writeback
  │    ▼
  │    S ◄──── Read hit
  │    │
  │    │ BusRdX (snooped) = invalidate
  │    ▼
  │    I ──── Read miss ──► BusRd ──► S or E
  │               └──── Write miss ──► BusRdX ──► M
  │
  └── E ──── Write hit ──► M
             Read hit
```

**Protocol Messages:**
```
BusRd  (read request):    broadcast when cache miss on read
BusRdX (excl request):   broadcast when write → invalidate all sharers
```

### 2.5 PBFT Consensus

```
Konfigurasi: n=4, f=1 (tolerates 1 Byzantine fault)
Formula: n ≥ 3f + 1 → 4 ≥ 4 ✓

3-Phase Protocol:
                    Client
                      │
                      │ REQUEST
                      ▼
                   Primary (P)
                      │
              ┌───────┴─────────┐
              │   PRE-PREPARE   │  Broadcast to all replicas
              └───────┬─────────┘
              ┌───────┴─────────┐
              │    PREPARE      │  Each replica → all (2f PREPARE → prepared)
              └───────┬─────────┘
              ┌───────┴─────────┐
              │     COMMIT      │  Each replica → all (2f+1 COMMIT → commit)
              └───────┬─────────┘
                      │
                   EXECUTE + REPLY ──► Client (accepts f+1 matching replies)

View Change:
  Timeout ──► VIEW-CHANGE broadcast ──► 2f+1 votes ──► NEW-VIEW
  New primary = (view + 1) mod n
```

**Byzantine Detection:**
- Digest mismatch in PRE-PREPARE → reject + increment counter
- Inconsistent PREPARE messages → reject
- Node with `PBFT_BYZANTINE=true` sends conflicting digests

### 2.6 Security Layer

```
TLS Flow:
  CA (self-signed)
    ├── lock-node-1.crt
    ├── lock-node-2.crt
    ├── queue-node-1.crt
    └── ... (per node)

  Node A ──TLS handshake──► Node B
         ◄── verify cert (signed by CA) ──

RBAC:
  Token: JWT {sub, role, exp, jti}

  Role         │ Permissions
  ─────────────┼──────────────────────────────────────────────────
  admin        │ all
  lock_client  │ lock:acquire, lock:release, lock:read
  producer     │ queue:publish
  consumer     │ queue:consume, queue:ack
  cache_client │ cache:read, cache:write, cache:delete
  node         │ node:internal + subset of all

Audit Log (tamper-proof):
  entry_n = {timestamp, event, actor, resource, result, prev_hash, hash}
  hash = SHA256(fields + prev_hash)
  
  entry_0: prev_hash="000...0"
  entry_1: prev_hash=hash_0
  entry_2: prev_hash=hash_1
  ...
  Any modification of entry_k breaks the chain from k onwards.
```

---

## 3. Deployment Architecture

```
Host Machine
└── Docker Engine
    └── dist-sync-net (bridge network)
        ├── redis:6379
        ├── lock-node-1:8001 ─┐
        ├── lock-node-2:8001 ─┤── Raft cluster
        ├── lock-node-3:8001 ─┘
        ├── queue-node-1:8011 ─┐
        ├── queue-node-2:8011 ─┤── Hash ring
        ├── queue-node-3:8011 ─┘
        ├── cache-node-1:8021 ─┐
        ├── cache-node-2:8021 ─┤── MESI cluster
        ├── cache-node-3:8021 ─┘
        ├── pbft-node-1:8031 ─┐
        ├── pbft-node-2:8031 ─┤── PBFT cluster
        ├── pbft-node-3:8031 ─┤   (node-4 can be Byzantine)
        └── pbft-node-4:8031 ─┘
```

---

## 4. Data Flow Diagrams

### Lock Acquire Flow
```
Client ──POST /lock/acquire──► Leader Node
                                    │
                          Is Leader?─── No ──► Return {leader_url}
                                    │
                                   Yes
                                    │
                          Can grant?─── No ──► Wait queue (max 10s)
                                    │
                                   Yes
                                    │
                          Append to Raft log
                                    │
                          Replicate to majority
                                    │
                          Commit + Apply
                                    │
                          Return {lock_id, ttl}
```

### Queue Publish Flow
```
Producer ──POST /queue/publish──► Any Queue Node
                                        │
                              SHA256(message_id) → ring position
                                        │
                              Target node == self? ─── No ──► Forward HTTP
                                        │
                                       Yes
                                        │
                              HSET queue:msg:{id} → Redis
                              ZADD queue:{topic}:pending → Redis
                                        │
                              Return {success, message_id}
```

### Cache Read Flow
```
Client ──GET /cache/get?key=K──► Cache Node
                                      │
                            Local cache hit? ─── Yes ──► Return value
                                      │
                                      No (INVALID/MISS)
                                      │
                            Broadcast BusRd to peers
                                      │
                            Any peer has data?─── Yes ──► state=SHARED
                                      │
                                      No
                                      │
                            Fetch from Redis backing store
                                      │
                            state=EXCLUSIVE, store in local cache
                                      │
                            Return value
```
