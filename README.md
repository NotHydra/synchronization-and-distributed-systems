# Distributed Synchronization System

**Mata Kuliah:** Sistem Parallel dan Terdistribusi

**NIM:** 11231089

**Nama:** Rizky Irswanda Ramadhana

> Implementasi lengkap sistem sinkronisasi terdistribusi mencakup Distributed Lock Manager (Raft), Distributed Queue (Consistent Hashing), Cache Coherence (MESI), PBFT Byzantine Fault Tolerance, dan Security Layer (TLS + RBAC + Audit Logging).

---

## Arsitektur Singkat

```mermaid
graph TB
    subgraph LM["Lock Manager (Raft)"]
        LN1["lock-node-1:8001"]
        LN2["lock-node-2:8002"]
        LN3["lock-node-3:8003"]
    end

    subgraph QS["Queue System"]
        QN1["queue-node-1:8011"]
        QN2["queue-node-2:8012"]
        QN3["queue-node-3:8013"]
    end

    subgraph CM["Cache (MESI)"]
        CN1["cache-node-1:8021"]
        CN2["cache-node-2:8022"]
        CN3["cache-node-3:8023"]
    end

    subgraph PBFT["PBFT Cluster"]
        PN1["pbft-node-1:8031"]
        PN2["pbft-node-2:8032"]
        PN3["pbft-node-3:8033"]
        PN4["pbft-node-4:8034 (Byzantine)"]
    end

    Redis["Redis :6379<br/>(backing store)"]

    LN1 --> Redis
    LN2 --> Redis
    LN3 --> Redis
    QN1 --> Redis
    QN2 --> Redis
    QN3 --> Redis
    CN1 --> Redis
    CN2 --> Redis
    CN3 --> Redis
    PN1 --> Redis
    PN2 --> Redis
    PN3 --> Redis
    PN4 --> Redis
```

---

## Quick Start

```bash
# 1. Jalankan semua services
docker compose -f docker/docker-compose.yml up --build -d

# 2. Tunggu semua healthy (±30 detik)
docker compose -f docker/docker-compose.yml ps

# 3. Jalankan demo
bash scripts/demo.sh
```

---

## Fitur Utama

| Komponen                 | Algoritma                                  |
| ------------------------ | ------------------------------------------ |
| Distributed Lock Manager | Raft Consensus, deadlock detection         |
| Distributed Queue        | Consistent Hashing, at-least-once delivery |
| Cache Coherence          | MESI Protocol, LRU replacement             |
| Containerization         | Docker + docker-compose                    |
| **PBFT (Bonus)**         | Byzantine Fault Tolerance, n=4, f=1        |
| **Security (Bonus)**     | TLS, JWT+RBAC, tamper-proof audit log      |

---

## API Endpoints

### Lock Manager (port 8001-8003)

```
POST /lock/acquire   — Acquire shared/exclusive lock
POST /lock/release   — Release a lock
GET  /lock/status    — Lock status per resource
GET  /lock/all       — All active locks
GET  /raft/status    — Raft consensus status
```

### Queue System (port 8011-8013)

```
POST /queue/publish  — Publish message to topic
POST /queue/consume  — Consume next message
POST /queue/ack      — Acknowledge received message
GET  /queue/status   — Queue stats per topic
GET  /queue/ring     — Hash ring topology
```

### Cache System (port 8021-8023)

```
GET  /cache/get      — Read cache entry (triggers BusRd if miss)
POST /cache/put      — Write cache entry (triggers BusRdX)
POST /cache/delete   — Delete cache entry
GET  /cache/stats    — MESI stats + latency
GET  /cache/state    — MESI state of specific key
```

### PBFT (port 8031-8034)

```
POST /pbft/request   — Submit request to PBFT cluster
GET  /pbft/status    — Node status (view, primary, byzantine)
GET  /pbft/log       — Committed entries log
```

### Common (semua node)

```
GET  /health         — Health check
GET  /metrics        — Prometheus/JSON metrics
```

---

## Testing & Validation

### Test Results

✅ **50/50 Unit Tests PASSED** (15 tests per component)

- test_cache.py: 15/15 ✓ (MESI protocol, LRU eviction, state transitions)
- test_pbft.py: 11/11 ✓ (consensus, digest, view changes)
- test_queue.py: 13/13 ✓ (consistent hashing, publish/consume/ACK)
- test_raft.py: 11/11 ✓ (election, log replication, leader selection)

✅ **9/9 Integration Tests PASSED**

- Health checks, lock acquire/release, shared locks, exclusive blocks
- Publish/consume, cache coherence, PBFT request commit

✅ **14/14 Docker Containers HEALTHY**

- 3 lock nodes, 3 queue nodes, 3 cache nodes, 4 PBFT nodes, Redis

### Run Tests

```bash
# Unit tests
pytest tests/unit/ -v

# Integration tests (perlu Docker running)
docker compose -f docker/docker-compose.yml up -d
pytest tests/integration/ -v -m integration

# Performance benchmarks
python benchmarks/load_test_scenarios.py

# Locust load test (interactive web UI)
locust -f benchmarks/load_test_scenarios.py --host http://localhost
```

---

## Repository & Dokumentasi

**GitHub Repository:**

[NotHydra/synchronization-and-distributed-systems](https://github.com/NotHydra/synchronization-and-distributed-systems)

**Dokumentasi Lengkap:**

- [📐 Arsitektur Sistem](docs/architecture.md) — Diagram, komponen, data flow
- [📚 API Specification](docs/api_spec.yaml) — OpenAPI 3.0 endpoint spec
- [🚀 Deployment Guide](docs/deployment_guide.md) — Setup, troubleshooting, scaling

---

## Video Demo

📺 **[Distributed Synchronization System - Full Demo](https://youtu.be/yzFiHP3KT84)**

---

## Laporan PDF

📺 **[Distributed Synchronization System - Laporan PDF](https://drive.google.com/file/d/1OiKKc1NjDxR1FsA9XGbi25bwTXmg3ibM/view?usp=sharing)**

---

## Technology Stack

| Layer                | Tech                             |
| -------------------- | -------------------------------- |
| **Runtime**          | Python 3.11 + asyncio            |
| **Networking**       | aiohttp (HTTP)                   |
| **Storage**          | Redis 7 (persistent state)       |
| **Containerization** | Docker + docker-compose          |
| **Security**         | cryptography (TLS), PyJWT (auth) |
| **Testing**          | pytest, locust (load test)       |
| **Monitoring**       | Prometheus metrics               |

---

## Project Structure

```
project/
├── src/
│   ├── nodes/
│   │   ├── base_node.py           # HTTP server + heartbeat
│   │   ├── lock_manager.py        # Raft + distributed locks
│   │   ├── queue_node.py          # Consistent hashing queue
│   │   └── cache_node.py          # MESI cache coherence
│   ├── consensus/
│   │   ├── raft.py                # Raft algorithm
│   │   └── pbft.py                # Byzantine FT (bonus)
│   ├── communication/
│   │   ├── message_passing.py     # Inter-node message bus
│   │   └── failure_detector.py    # Heartbeat-based detection
│   ├── security/                  # TLS, RBAC, audit (bonus)
│   │   ├── tls_manager.py
│   │   ├── rbac.py
│   │   └── audit_logger.py
│   └── utils/
│       ├── config.py              # Config loader
│       └── metrics.py             # Prometheus metrics
├── tests/
│   ├── unit/                      # 50 tests (all passing)
│   ├── integration/               # 9 tests (all passing)
│   └── performance/               # Benchmarks
├── docker/
│   ├── docker-compose.yml         # 14 services
│   └── Dockerfile.*               # Base images
├── docs/
│   ├── architecture.md            # System design
│   ├── api_spec.yaml              # OpenAPI spec
│   └── deployment_guide.md        # Deploy instructions
├── scripts/
│   ├── demo.sh                    # Run all demos
│   └── generate_certs.sh          # TLS cert generation
├── requirements.txt
├── .env.example
├── README.md (this file)
└── VIDEO_SCRIPT.md                # Video production guide
```

---

## Requirements

- **Docker & Docker Compose** (untuk containerization)
- **Python 3.11+** (local development)
- **Redis 7+** (untuk persistent state)
- **At least 4GB RAM** (untuk 14 containers)

---

## Quick Setup (Development)

```bash
# 1. Clone repository & enter directory
cd project

# 2. Create Python venv
python3.11 -m venv venv
source venv/bin/activate  # on Windows: venv\Scripts\activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Copy .env example
cp .env.example .env

# 5. Start Docker services
docker compose -f docker/docker-compose.yml up --build -d

# 6. Wait for containers to be healthy
docker compose -f docker/docker-compose.yml ps

# 7. Run demo
bash scripts/demo.sh

# 8. Run tests
pytest tests/unit/ -v
pytest tests/integration/ -v
```

---

## Troubleshooting

**Container fails to start:**

```bash
# Check logs
docker compose logs [service-name]

# Rebuild images
docker compose build --no-cache
```

**Redis connection refused:**

```bash
# Verify Redis is running
docker compose ps redis

# Restart Redis
docker compose restart redis
```

**Port already in use:**

```bash
# Find process using port
lsof -i :8001

# Kill process or change ports in docker-compose.yml
```

Lihat [docs/deployment_guide.md](docs/deployment_guide.md) untuk troubleshooting lengkap.

---

## Performance Characteristics

| Component        | Metric           | Value                       |
| ---------------- | ---------------- | --------------------------- |
| **Lock Manager** | Leader election  | 150-300ms                   |
| **Lock Manager** | Log replication  | <100ms (quorum commit)      |
| **Queue**        | Message latency  | <100ms (publish-to-consume) |
| **Queue**        | Throughput       | 600+ msg/sec                |
| **Cache**        | Hit rate         | 45-65%                      |
| **Cache**        | State transition | <10ms (BusRd/BusRdX)        |
| **PBFT**         | 3-phase protocol | <500ms (4 nodes)            |

---