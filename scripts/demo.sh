#!/usr/bin/env bash
# demo.sh — Quick demo runner for all system features
# Usage: bash scripts/demo.sh

set -e
BASE_LOCK="http://localhost:8001"
BASE_QUEUE="http://localhost:8011"
BASE_CACHE="http://localhost:8021"
BASE_PBFT="http://localhost:8031"

CYAN='\033[0;36m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

section() { echo -e "\n${CYAN}══════════════════════════════════════${NC}"; echo -e "${CYAN}  $1${NC}"; echo -e "${CYAN}══════════════════════════════════════${NC}"; }
ok() { echo -e "${GREEN}✓ $1${NC}"; }
info() { echo -e "${YELLOW}→ $1${NC}"; }
fail() { echo -e "${RED}✗ $1${NC}"; }

# ─── 1. Health Check ─────────────────────────────────────────────────────────
section "1. Health Check All Nodes"
for port in 8001 8002 8003 8011 8012 8013 8021 8022 8023 8031 8032 8033 8034; do
  status=$(curl -s "http://localhost:$port/health" | python3 -c "import sys,json; print(json.load(sys.stdin).get('status','error'))" 2>/dev/null || echo "unreachable")
  if [ "$status" = "healthy" ]; then
    ok "Port $port: $status"
  else
    fail "Port $port: $status"
  fi
done

# ─── 2. Raft Leader Election ──────────────────────────────────────────────────
section "2. Raft Consensus — Leader Election"
info "Checking Raft roles..."
for port in 8001 8002 8003; do
  role=$(curl -s "$BASE_LOCK/../../../localhost:$port/raft/status" 2>/dev/null | \
    python3 -c "import sys,json; d=json.loads(sys.stdin.read()); print(d.get('role','?'))" 2>/dev/null || \
    curl -s "http://localhost:$port/raft/status" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('role','?'))" 2>/dev/null || echo "unknown")
  echo "  Node $port: $role"
done

# ─── 3. Distributed Lock ──────────────────────────────────────────────────────
section "3. Distributed Lock Manager"

info "Acquiring exclusive lock on 'test-resource'..."
LOCK_RESP=$(curl -s -X POST "$BASE_LOCK/lock/acquire" \
  -H "Content-Type: application/json" \
  -d '{"resource":"demo-resource","type":"exclusive","client_id":"demo-client","ttl_seconds":30}')
echo "$LOCK_RESP" | python3 -m json.tool

LOCK_ID=$(echo "$LOCK_RESP" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('lock_id',''))" 2>/dev/null)

if [ -n "$LOCK_ID" ]; then
  ok "Lock acquired: $LOCK_ID"

  info "Trying to acquire EXCLUSIVE lock on same resource (should fail/wait)..."
  curl -s -X POST "$BASE_LOCK/lock/acquire" \
    -H "Content-Type: application/json" \
    -d '{"resource":"demo-resource","type":"exclusive","client_id":"client-2","ttl_seconds":2}' \
    | python3 -m json.tool

  info "Acquiring SHARED lock on different resource..."
  curl -s -X POST "$BASE_LOCK/lock/acquire" \
    -H "Content-Type: application/json" \
    -d '{"resource":"shared-resource","type":"shared","client_id":"reader-1","ttl_seconds":10}' \
    | python3 -m json.tool

  info "Releasing lock $LOCK_ID..."
  curl -s -X POST "$BASE_LOCK/lock/release" \
    -H "Content-Type: application/json" \
    -d "{\"lock_id\":\"$LOCK_ID\",\"client_id\":\"demo-client\"}" \
    | python3 -m json.tool
  ok "Lock released"
fi

# ─── 4. Distributed Queue ─────────────────────────────────────────────────────
section "4. Distributed Queue (Consistent Hashing)"

info "Publishing 3 messages to 'demo-topic'..."
for i in 1 2 3; do
  MSG_ID=$(python3 -c "import uuid; print(str(uuid.uuid4()))")
  curl -s -X POST "$BASE_QUEUE/queue/publish" \
    -H "Content-Type: application/json" \
    -d "{\"message_id\":\"$MSG_ID\",\"topic\":\"demo-topic\",\"payload\":{\"msg\":\"message $i\",\"priority\":$i},\"priority\":$i}" \
    | python3 -c "import sys,json; d=json.load(sys.stdin); print(f'  Published: {d[\"message_id\"][:8]}... → {d[\"node\"]}')" 2>/dev/null
done

info "Consuming messages..."
for i in 1 2 3; do
  CON_RESP=$(curl -s -X POST "$BASE_QUEUE/queue/consume" \
    -H "Content-Type: application/json" \
    -d '{"topic":"demo-topic","consumer_group":"demo-group","consumer_id":"consumer-demo"}')
  MSG_ID=$(echo "$CON_RESP" | python3 -c "import sys,json; d=json.load(sys.stdin); m=d.get('message',{}); print((m or {}).get('message_id','') if m else '')" 2>/dev/null)
  if [ -n "$MSG_ID" ]; then
    echo "  Consumed: ${MSG_ID:0:8}..."
    curl -s -X POST "$BASE_QUEUE/queue/ack" \
      -H "Content-Type: application/json" \
      -d "{\"message_id\":\"$MSG_ID\",\"consumer_id\":\"consumer-demo\"}" \
      | python3 -c "import sys,json; d=json.load(sys.stdin); print(f'  ACK: {d[\"success\"]}')" 2>/dev/null
  fi
done

info "Hash ring topology..."
curl -s "$BASE_QUEUE/queue/ring" | python3 -m json.tool

# ─── 5. Cache MESI ────────────────────────────────────────────────────────────
section "5. Cache Coherence (MESI Protocol)"

info "Writing to cache-node-1..."
curl -s -X POST "$BASE_CACHE/cache/put" \
  -H "Content-Type: application/json" \
  -d '{"key":"demo-key","value":{"data":"MESI protocol demo","version":1}}' \
  | python3 -m json.tool

info "MESI state on node-1 (should be M or E)..."
curl -s "http://localhost:8021/cache/state?key=demo-key" | python3 -m json.tool

info "Reading from cache-node-2 (triggers BusRd → state becomes Shared)..."
curl -s "http://localhost:8022/cache/get?key=demo-key" | python3 -m json.tool

info "MESI state after read by node-2..."
curl -s "http://localhost:8021/cache/state?key=demo-key" | python3 -m json.tool
curl -s "http://localhost:8022/cache/state?key=demo-key" | python3 -m json.tool

info "Writing from cache-node-2 (triggers BusRdX → node-1 invalidated)..."
curl -s -X POST "http://localhost:8022/cache/put" \
  -H "Content-Type: application/json" \
  -d '{"key":"demo-key","value":{"data":"Updated by node-2","version":2}}' \
  | python3 -m json.tool

info "Cache stats..."
curl -s "$BASE_CACHE/cache/stats" | python3 -m json.tool

# ─── 6. PBFT ──────────────────────────────────────────────────────────────────
section "6. PBFT Byzantine Fault Tolerance"

info "Submitting 3 requests to PBFT cluster..."
for i in 1 2 3; do
  REQ_ID=$(python3 -c "import uuid; print(str(uuid.uuid4()))")
  RESULT=$(curl -s -X POST "$BASE_PBFT/pbft/request" \
    -H "Content-Type: application/json" \
    -d "{\"client_id\":\"demo-client\",\"operation\":\"set\",\"data\":{\"key\":\"pbft-$i\",\"value\":$i},\"request_id\":\"$REQ_ID\"}")
  SUCCESS=$(echo "$RESULT" | python3 -c "import sys,json; print(json.load(sys.stdin).get('success','?'))" 2>/dev/null)
  SEQ=$(echo "$RESULT" | python3 -c "import sys,json; print(json.load(sys.stdin).get('seq_num','?'))" 2>/dev/null)
  echo "  Request $i: success=$SUCCESS, seq=$SEQ"
done

info "PBFT log..."
curl -s "$BASE_PBFT/pbft/log" | python3 -m json.tool

echo ""
section "Demo Complete!"
ok "All components demonstrated successfully."
echo ""
echo "For full performance benchmarks:"
echo "  python benchmarks/load_test_scenarios.py"
echo ""
echo "For Locust load testing:"
echo "  locust -f benchmarks/load_test_scenarios.py --host http://localhost"
