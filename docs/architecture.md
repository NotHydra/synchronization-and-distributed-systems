# Arsitektur Sistem: Distributed Synchronization System

**NIM:** 11231089 | **Nama:** Rizky Irswanda Ramadhana

---

## 1. Gambaran Umum

Sistem terdiri dari empat subsistem terdistribusi yang berjalan secara independen namun saling berbagi infrastruktur Redis dan Docker network.

```mermaid
graph TB
    subgraph Sys["Distributed Sync System"]
        subgraph LM["🔐 Lock Manager (Raft)"]
            LN1["lock-node-1:8001"]
            LN2["lock-node-2:8002"]
            LN3["lock-node-3:8003"]
        end
        
        subgraph QS["📨 Queue (Hash Ring)"]
            QN1["queue-node-1:8011"]
            QN2["queue-node-2:8012"]
            QN3["queue-node-3:8013"]
        end
        
        subgraph CS["💾 Cache (MESI)"]
            CN1["cache-node-1:8021"]
            CN2["cache-node-2:8022"]
            CN3["cache-node-3:8023"]
        end
        
        subgraph PBFT["⚡ PBFT (Byzantine FT)"]
            PN1["pbft-node-1:8031"]
            PN2["pbft-node-2:8032"]
            PN3["pbft-node-3:8033"]
            PN4["pbft-node-4:8034 (Byzantine)"]
        end
        
        Redis["🔴 Redis:6379<br/>(State Store)"]
    end
    
    Network["dist-sync-net (Docker Bridge)"]
    
    LN1 -->|state| Redis
    LN2 -->|state| Redis
    LN3 -->|state| Redis
    QN1 -->|state| Redis
    QN2 -->|state| Redis
    QN3 -->|state| Redis
    CN1 -->|state| Redis
    CN2 -->|state| Redis
    CN3 -->|state| Redis
    PN1 -->|state| Redis
    PN2 -->|state| Redis
    PN3 -->|state| Redis
    PN4 -->|state| Redis
    
    Sys -.->|via| Network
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

**Raft State Machine:**

```mermaid
stateDiagram-v2
    [*] --> FOLLOWER
    
    FOLLOWER --> CANDIDATE: election timeout (150-300ms)
    CANDIDATE --> LEADER: receive majority votes
    CANDIDATE --> FOLLOWER: receive AppendEntries from leader
    CANDIDATE --> CANDIDATE: new election timeout (retry)
    LEADER --> FOLLOWER: discover higher term or network partition
    FOLLOWER --> FOLLOWER: heartbeat received (50ms)
```

**Log Entry Format:**
```
{
  term: int,          # Leader's term when entry created
  index: int,         # Position in log
  command: str,       # "acquire_lock", "release_lock", etc
  data: dict          # Command data (resource, client_id, etc)
}
```

**RPC Messages:**
- `RequestVote(term, candidateId, lastLogIndex, lastLogTerm)`
- `AppendEntries(term, leaderId, prevLogIndex, prevLogTerm, entries[], leaderCommit)`

**Lock Acquisition Flow:**

```mermaid
flowchart TD
    A["ACQUIRE_REQUEST<br/>(client_id, resource, type)"] -->B{Can Grant?}
    B -->|No| C["Add to Wait Queue<br/>(max 10s timeout)"]
    C -->|Timeout| D["LOCK_TIMEOUT"]
    B -->|Yes| E["Submit to Raft Log<br/>(command=acquire_lock)"]
    E -->F["Replicate to Majority<br/>(leader → followers)"]
    F -->G{Quorum<br/>Commit?}
    G -->|No| H["LOCK_FAILED"]
    G -->|Yes| I["Apply to In-Memory State"]
    I -->J["LOCK_GRANTED<br/>(return lock_id)"]
```

### 2.3 Distributed Queue (Consistent Hashing)

**Consistent Hash Ring (n=3 nodes, vnodes=150/node):**

```mermaid
graph TB
    subgraph Ring["Hash Ring (SHA256)"]
        Q1_1["Q1 (vnode 0-49)"]
        Q2_1["Q2 (vnode 50-99)"]
        Q3_1["Q3 (vnode 100-149)"]
        Q1_2["Q1 (vnode 150-199)"]
        Q2_2["Q2 (vnode 200-249)"]
        Q3_2["Q3 (vnode 250-299)"]
    end
    
    subgraph Route["Message Routing"]
        MsgID["Message ID"]
        Hash["SHA256(msg_id)"]
        Mod["mod 2^32"]
        FindNode["Find nearest node<br/>clockwise"]
    end
    
    MsgID -->Hash -->Mod -->FindNode
    FindNode -->|maps to| Ring
```

**Message Lifecycle:**

```mermaid
stateDiagram-v2
    [*] --> PENDING: PUBLISH
    PENDING --> DELIVERED: CONSUME<br/>(move to inflight)
    DELIVERED --> ACKNOWLEDGED: ACK<br/>within 30s
    DELIVERED --> PENDING: No ACK<br/>(max 3 retries)
    PENDING --> DLQ: retry > max
    ACKNOWLEDGED --> [*]
    DLQ --> [*]
```

**At-Least-Once Delivery Guarantee:**
- Producer publishes → stored in Redis sorted set (ZADD)
- Consumer consumes → message moved to inflight set
- Consumer must ACK within 30 seconds
- If no ACK → retry up to 3 times
- After 3 failures → message moves to Dead Letter Queue

### 2.4 Cache Coherence (MESI Protocol)

**Cache States:**
- **M (Modified)**: Cache has exclusive dirty copy (not in main memory)
- **E (Exclusive)**: Cache has exclusive clean copy (identical to memory)
- **S (Shared)**: Cache has clean copy (shared with other caches)
- **I (Invalid)**: Cache line is stale/absent (must fetch from memory)

**State Transition Diagram:**

```mermaid
stateDiagram-v2
    [*] --> I
    
    I --> S: Read hit<br/>(BusRd broadcast)
    I --> E: Read miss<br/>(exclusive fetch)
    I --> M: Write miss<br/>(BusRdX broadcast)
    
    E --> M: Write hit
    E --> I: BusRdX<br/>(snooped)
    E --> S: BusRd<br/>(snooped)
    
    S --> M: Write hit<br/>(BusRdX broadcast)
    S --> I: BusRdX<br/>(snooped)
    S --> S: Read hit
    
    M --> S: BusRd<br/>(writeback + sharers)
    M --> I: BusRdX<br/>(snooped)
```

**Protocol Operations:**
- **BusRd**: Broadcast when cache miss on READ → all sharers respond, state →  S or E
- **BusRdX**: Broadcast when WRITE (invalidate all) → state → M (exclusive)

### 2.5 PBFT Consensus

**Configuration:** n=4 nodes, f=1 Byzantine fault (formula: n ≥ 3f+1 ✓)

**3-Phase Protocol:**

```mermaid
sequenceDiagram
    participant Client
    participant Primary
    participant R2 as Replica 2
    participant R3 as Replica 3
    participant R4 as Replica 4
    
    Client->>Primary: REQUEST
    
    Primary->>R2: PRE-PREPARE
    Primary->>R3: PRE-PREPARE
    Primary->>R4: PRE-PREPARE
    
    R2->>Primary: PREPARE
    R2->>R3: PREPARE
    R2->>R4: PREPARE
    R3->>R2: PREPARE
    R3->>R4: PREPARE
    R4->>R2: PREPARE
    R4->>R3: PREPARE
    
    Primary->>R2: COMMIT
    Primary->>R3: COMMIT
    Primary->>R4: COMMIT
    R2->>R3: COMMIT
    R2->>R4: COMMIT
    R3->>R4: COMMIT
    
    Primary->>Client: REPLY
    R2->>Client: REPLY
    R3->>Client: REPLY
```

**View Change Protocol:**

```mermaid
flowchart LR
    A["Timeout<br/>(no commit)"] -->B["Broadcast<br/>VIEW-CHANGE"]
    B -->C{2f+1<br/>votes?}
    C -->|Yes| D["Send NEW-VIEW<br/>(view+1)"]
    D -->E["New Primary<br/>(view mod n)"]
```

**Byzantine Detection:**
- Digest mismatch in PRE-PREPARE → reject + track Byzantine nodes
- Inconsistent PREPARE messages → detect Byzantine behaviors
- Node with `PBFT_BYZANTINE=true` sends conflicting digests to test resilience

### 2.6 Security Layer

**TLS Mutual Authentication:**

```mermaid
flowchart LR
    CA["CA<br/>(self-signed)"]
    CA -->|issues| L1["lock-node-1.crt"]
    CA -->|issues| L2["lock-node-2.crt"]
    CA -->|issues| Q1["queue-node-1.crt"]
    
    L1 -->|handshake| L2
    Q1 -->|handshake| L1
    
    L1 -->|verify| CA
    L2 -->|verify| CA
    Q1 -->|verify| CA
```

**RBAC Roles & Permissions:**

| Role | Permissions |
|------|------------|
| **admin** | all |
| **lock_client** | lock:acquire, lock:release, lock:read |
| **producer** | queue:publish |
| **consumer** | queue:consume, queue:ack |
| **cache_client** | cache:read, cache:write, cache:delete |
| **node** | node:internal RPC |

Auth Token: `JWT {sub, role, exp, jti}`

**Tamper-Proof Audit Log (SHA256 Chain):**

```mermaid
flowchart LR
    E0["entry_0<br/>{event, prev_hash='0'}<br/>hash=H0"]
    E1["entry_1<br/>{event, prev_hash=H0}<br/>hash=H1"]
    E2["entry_2<br/>{event, prev_hash=H1}<br/>hash=H2"]
    EN["entry_n<br/>{event, prev_hash=Hn-1}<br/>hash=Hn"]
    
    E0 -->|chain| E1 -->|chain| E2 -->|...| EN
    
    style E0 fill:#90EE90
    style E1 fill:#87CEEB
    style E2 fill:#87CEEB
    style EN fill:#87CEEB
```

Any modification of entry_k breaks the chain from k onwards.

---

## 3. Deployment Architecture

```mermaid
graph TB
    Host["🖥️ Host Machine"]
    Docker["🐳 Docker Engine"]
    Network["dist-sync-net<br/>(bridge network)"]
    Redis["🔴 redis:6379<br/>(State Store)"]
    
    Host -->|contains| Docker
    Docker -->|hosts| Network
    Network -->|service| Redis
    
    subgraph LCluster["🔐 Lock Manager<br/>(Raft Cluster)"]
        L1["lock-node-1:8001"]
        L2["lock-node-2:8002"]
        L3["lock-node-3:8003"]
    end
    
    subgraph QCluster["📨 Queue System<br/>(Hash Ring)"]
        Q1["queue-node-1:8011"]
        Q2["queue-node-2:8012"]
        Q3["queue-node-3:8013"]
    end
    
    subgraph CCluster["💾 Cache System<br/>(MESI)"]
        C1["cache-node-1:8021"]
        C2["cache-node-2:8022"]
        C3["cache-node-3:8023"]
    end
    
    subgraph PCluster["⚡ PBFT Consensus<br/>(Byzantine FT)"]
        P1["pbft-node-1:8031"]
        P2["pbft-node-2:8032"]
        P3["pbft-node-3:8033"]
        P4["pbft-node-4:8034<br/>(Byzantine)"]
    end
    
    Network -->|contains| LCluster
    Network -->|contains| QCluster
    Network -->|contains| CCluster
    Network -->|contains| PCluster
    
    L1 -.->|read/write| Redis
    L2 -.->|read/write| Redis
    L3 -.->|read/write| Redis
    Q1 -.->|read/write| Redis
    Q2 -.->|read/write| Redis
    Q3 -.->|read/write| Redis
    C1 -.->|read/write| Redis
    C2 -.->|read/write| Redis
    C3 -.->|read/write| Redis
    P1 -.->|read/write| Redis
    P2 -.->|read/write| Redis
    P3 -.->|read/write| Redis
    P4 -.->|read/write| Redis
```

---

## 4. Data Flow Diagrams

### Lock Acquire Flow

```mermaid
flowchart TD
    A["Client<br/>POST /lock/acquire"] -->B["Lock Manager Node"]
    B -->C{Is Leader?}
    C -->|No| D["Return leader_url"]
    C -->|Yes| E{Can Grant?}
    E -->|No| F["Add to Wait Queue<br/>(timeout 10s)"]
    F -->G["Timeout"]
    E -->|Yes| H["Append to Raft Log"]
    H -->I["Replicate to Majority"]
    I -->J{Quorum<br/>Commit?}
    J -->|No| K["Return error"]
    J -->|Yes| L["Apply to State"]
    L -->M["Return {lock_id, ttl}"]
```

### Queue Publish Flow

```mermaid
flowchart TD
    A["Producer<br/>POST /queue/publish"] -->B["Any Queue Node"]
    B -->C["Hash(message_id)<br/>to ring position"]
    C -->D{Target Node<br/>== self?}
    D -->|No| E["Forward HTTP<br/>to target node"]
    E -->F["Store in Redis"]
    D -->|Yes| F
    F -->G["HSET queue:msg:{id}"]
    F -->H["ZADD queue:{topic}:pending"]
    G -->I["Return {success, msg_id}"]
    H -->I
```

### Cache Read Flow

```mermaid
flowchart TD
    A["Client<br/>GET /cache/get?key=K"] -->B["Cache Node"]
    B -->C{Local Cache<br/>Hit?}
    C -->|Yes| D["Return value<br/>(MESI state ok)"]
    C -->|No| E["Broadcast BusRd<br/>to peers"]
    E -->F{Peer has<br/>data?}
    F -->|Yes| G["state=SHARED"]
    F -->|No| H["Fetch from Redis"]
    G -->I["Store in local cache"]
    H -->I
    I -->J["state=EXCLUSIVE"]
    J -->K["Return value"]
```
