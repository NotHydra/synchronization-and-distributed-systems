# Distributed Synchronization System

**Mata Kuliah:** Sistem Parallel dan Terdistribusi
**NIM:** 11231089 | **Nama:** Rizky Irswanda Ramadhana

> Implementasi lengkap sistem sinkronisasi terdistribusi mencakup Distributed Lock Manager (Raft), Distributed Queue (Consistent Hashing), Cache Coherence (MESI), dan PBFT Byzantine Fault Tolerance.

---

## Arsitektur Singkat

```
Lock Manager (Raft)    Queue System          Cache (MESI)
  lock-node-1:8001       queue-node-1:8011    cache-node-1:8021
  lock-node-2:8002       queue-node-2:8012    cache-node-2:8022
  lock-node-3:8003       queue-node-3:8013    cache-node-3:8023

PBFT Cluster                    Redis :6379
  pbft-node-1:8031              (backing store)
  pbft-node-2:8032
  pbft-node-3:8033
  pbft-node-4:8034 (can be Byzantine)
```

---

## Quick Start

```bash
# 1. Jalankan semua services
docker-compose -f docker/docker-compose.yml up --build -d

# 2. Tunggu semua healthy (±30 detik)
docker-compose -f docker/docker-compose.yml ps

# 3. Jalankan demo
bash scripts/demo.sh
```

---

## Fitur Utama

| Komponen | Algoritma | Poin |
|---|---|---|
| Distributed Lock Manager | Raft Consensus, deadlock detection | 25 |
| Distributed Queue | Consistent Hashing, at-least-once delivery | 20 |
| Cache Coherence | MESI Protocol, LRU replacement | 15 |
| Containerization | Docker + docker-compose | 10 |
| **PBFT (Bonus)** | Byzantine Fault Tolerance, n=4, f=1 | +10 |
| **Security (Bonus)** | TLS, JWT+RBAC, tamper-proof audit log | +5 |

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

## Testing

```bash
# Unit tests
pytest tests/unit/ -v

# Integration tests (perlu Docker running)
pytest tests/integration/ -v -m integration

# Performance benchmarks
python benchmarks/load_test_scenarios.py

# Locust load test
locust -f benchmarks/load_test_scenarios.py --host http://localhost
```

---

## Dokumentasi

- [Arsitektur Sistem](docs/architecture.md)
- [API Specification](docs/api_spec.yaml)
- [Deployment Guide](docs/deployment_guide.md)

---

## Video Demo

> Link video YouTube akan ditambahkan setelah upload.

---

## Teknologi

- **Python 3.11** dengan `asyncio` + `aiohttp`
- **Redis 7** untuk persistent state
- **Docker + docker-compose** untuk orchestration
- `cryptography` + `PyJWT` untuk security layer
- `pytest` + `locust` untuk testing & benchmarking
