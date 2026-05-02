# Deployment Guide

## Prerequisites

- Docker Engine 24.0+
- Docker Compose v2.0+
- Python 3.8+ (untuk local testing)
- curl (untuk verifikasi)

---

## 1. Quick Start

```bash
# Clone / masuk ke direktori project
cd project/

# Copy environment file
cp .env.example .env

# Build dan jalankan semua services
docker-compose -f docker/docker-compose.yml up --build -d

# Cek status semua container
docker-compose -f docker/docker-compose.yml ps

# Tunggu semua healthy (±30 detik)
watch docker-compose -f docker/docker-compose.yml ps
```

**Expected output:**
```
NAME           STATUS          PORTS
redis          healthy         0.0.0.0:6379->6379/tcp
lock-node-1    healthy         0.0.0.0:8001->8001/tcp
lock-node-2    healthy         0.0.0.0:8002->8001/tcp
lock-node-3    healthy         0.0.0.0:8003->8001/tcp
queue-node-1   healthy         0.0.0.0:8011->8011/tcp
queue-node-2   healthy         0.0.0.0:8012->8011/tcp
queue-node-3   healthy         0.0.0.0:8013->8011/tcp
cache-node-1   healthy         0.0.0.0:8021->8021/tcp
cache-node-2   healthy         0.0.0.0:8022->8021/tcp
cache-node-3   healthy         0.0.0.0:8023->8021/tcp
pbft-node-1    healthy         0.0.0.0:8031->8031/tcp
pbft-node-2    healthy         0.0.0.0:8032->8031/tcp
pbft-node-3    healthy         0.0.0.0:8033->8031/tcp
pbft-node-4    healthy         0.0.0.0:8034->8031/tcp
```

---

## 2. Verifikasi Sistem

### 2.1 Health Check Semua Node

```bash
for port in 8001 8002 8003 8011 8012 8013 8021 8022 8023 8031 8032 8033 8034; do
  echo -n "Port $port: "
  curl -s http://localhost:$port/health | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['status'])"
done
```

### 2.2 Raft Leader Election

```bash
# Cek status Raft di semua lock nodes
for port in 8001 8002 8003; do
  echo "=== Lock Node $port ==="
  curl -s http://localhost:$port/raft/status | python3 -m json.tool
done
```

Salah satu node harus menunjukkan `"role": "leader"`.

### 2.3 Test Lock Manager

```bash
# Acquire exclusive lock
curl -s -X POST http://localhost:8001/lock/acquire \
  -H "Content-Type: application/json" \
  -d '{"resource":"test-resource","type":"exclusive","client_id":"client-1","ttl_seconds":30}' \
  | python3 -m json.tool

# Simpan lock_id dari response, lalu release
LOCK_ID="<lock_id dari response>"
curl -s -X POST http://localhost:8001/lock/release \
  -H "Content-Type: application/json" \
  -d "{\"lock_id\":\"$LOCK_ID\",\"client_id\":\"client-1\"}" \
  | python3 -m json.tool
```

### 2.4 Test Queue System

```bash
# Publish message
curl -s -X POST http://localhost:8011/queue/publish \
  -H "Content-Type: application/json" \
  -d '{"topic":"test","payload":{"msg":"hello distributed world"},"priority":1}' \
  | python3 -m json.tool

# Consume message
curl -s -X POST http://localhost:8011/queue/consume \
  -H "Content-Type: application/json" \
  -d '{"topic":"test","consumer_group":"grp1","consumer_id":"consumer-1"}' \
  | python3 -m json.tool

# Ack message (gunakan message_id dari consume response)
MSG_ID="<message_id dari consume>"
curl -s -X POST http://localhost:8011/queue/ack \
  -H "Content-Type: application/json" \
  -d "{\"message_id\":\"$MSG_ID\",\"consumer_id\":\"consumer-1\"}" \
  | python3 -m json.tool
```

### 2.5 Test Cache MESI

```bash
# Write ke node 1
curl -s -X POST http://localhost:8021/cache/put \
  -H "Content-Type: application/json" \
  -d '{"key":"test-key","value":{"data":"mesi test"}}' \
  | python3 -m json.tool

# Read dari node 1 (state = Modified atau Exclusive)
curl -s "http://localhost:8021/cache/get?key=test-key" | python3 -m json.tool

# Read dari node 2 (trigger BusRd → state = Shared)
curl -s "http://localhost:8022/cache/get?key=test-key" | python3 -m json.tool

# Stats MESI
curl -s http://localhost:8021/cache/stats | python3 -m json.tool

# MESI state inspection
curl -s "http://localhost:8021/cache/state?key=test-key" | python3 -m json.tool
curl -s "http://localhost:8022/cache/state?key=test-key" | python3 -m json.tool
```

### 2.6 Test PBFT

```bash
# Submit request ke primary (node-1)
curl -s -X POST http://localhost:8031/pbft/request \
  -H "Content-Type: application/json" \
  -d '{"client_id":"client-1","operation":"set","data":{"key":"pbft-test","val":42}}' \
  | python3 -m json.tool

# Cek status semua PBFT nodes
for port in 8031 8032 8033 8034; do
  echo "=== PBFT Node $port ==="
  curl -s http://localhost:$port/pbft/status | python3 -m json.tool
done

# Lihat log
curl -s http://localhost:8031/pbft/log | python3 -m json.tool
```

---

## 3. Demo Script

```bash
# Jalankan demo lengkap
bash scripts/demo.sh
```

---

## 4. Running Tests

### 4.1 Unit Tests (tidak perlu Docker)

```bash
cd project/
pip install -r requirements.txt
pytest tests/unit/ -v
```

### 4.2 Integration Tests (perlu Docker running)

```bash
pytest tests/integration/ -v -m integration
```

### 4.3 Performance Benchmarks

```bash
# Quick benchmark
python benchmarks/load_test_scenarios.py

# Locust load test (web UI di http://localhost:8089)
locust -f benchmarks/load_test_scenarios.py --host http://localhost

# Locust headless (50 users, 5 spawn/s, 60s)
locust -f benchmarks/load_test_scenarios.py \
  --host http://localhost \
  --users 50 --spawn-rate 5 \
  --run-time 60s --headless \
  --html benchmarks/report.html
```

---

## 5. Byzantine Fault Tolerance Demo

```bash
# Aktifkan node Byzantine (node-4)
docker-compose -f docker/docker-compose.yml stop pbft-node-4

# Edit environment dan restart dengan PBFT_BYZANTINE=true
docker-compose -f docker/docker-compose.yml run \
  -e PBFT_BYZANTINE=true \
  -e NODE_ID=pbft-node-4 \
  -e NODE_PORT=8031 \
  -e PBFT_PEERS="http://pbft-node-1:8031,http://pbft-node-2:8031,http://pbft-node-3:8031" \
  pbft-node-4

# Submit requests — sistem tetap berjalan dengan 1 Byzantine node
curl -s -X POST http://localhost:8031/pbft/request \
  -H "Content-Type: application/json" \
  -d '{"client_id":"test","operation":"byzantine-test","data":{"proof":"still_works"}}' \
  | python3 -m json.tool
```

---

## 6. Network Partition Simulation

```bash
# Isolasi lock-node-1 dari cluster
docker network disconnect dist-sync-net lock-node-1

# Observe re-election
sleep 1
for port in 8002 8003; do
  echo "Node $port role:"
  curl -s http://localhost:$port/raft/status | python3 -c \
    "import sys,json; d=json.load(sys.stdin); print(d['role'])"
done

# Restore node
docker network connect dist-sync-net lock-node-1
```

---

## 7. Scaling

```bash
# Scale queue nodes ke 5
docker-compose -f docker/docker-compose.yml up -d --scale queue-node=5

# Scale cache nodes ke 4
docker-compose -f docker/docker-compose.yml up -d --scale cache-node=4
```

---

## 8. Logs & Monitoring

```bash
# Semua logs
docker-compose -f docker/docker-compose.yml logs -f

# Log satu service
docker-compose -f docker/docker-compose.yml logs -f lock-node-1

# Prometheus metrics
curl -s http://localhost:8001/metrics

# JSON metrics
curl -s -H "Accept: application/json" http://localhost:8021/metrics
```

---

## 9. Cleanup

```bash
# Stop semua
docker-compose -f docker/docker-compose.yml down

# Stop + hapus volumes
docker-compose -f docker/docker-compose.yml down -v

# Hapus images
docker-compose -f docker/docker-compose.yml down --rmi all
```

---

## 10. Troubleshooting

| Problem | Solusi |
|---------|--------|
| Container tidak mau start | `docker-compose logs <service>` untuk melihat error |
| Raft tidak ada leader | Pastikan semua 3 lock nodes running dan bisa saling reach |
| Lock acquire return `not_leader` | Cek Raft status, mungkin belum ada leader terpilih |
| Queue consume return `no_messages` | Pastikan sudah publish ke topic yang sama |
| Cache miss terus | Pastikan Redis running (`docker exec redis redis-cli ping`) |
| PBFT tidak commit | Pastikan ≥ 3 dari 4 PBFT nodes running (quorum = 2f+1 = 3) |
| Build failure | `docker-compose build --no-cache` untuk fresh build |
| Port conflict | Cek `ss -tlnp | grep 800` untuk port yang sudah dipakai |
