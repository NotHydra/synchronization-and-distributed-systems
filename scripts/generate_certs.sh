#!/usr/bin/env bash
# generate_certs.sh — Generate TLS certificates for all nodes
# Usage: bash scripts/generate_certs.sh

set -e
cd "$(dirname "$0")/.."

echo "Generating TLS certificates via Python..."
python3 - <<'EOF'
from src.security.tls_manager import TLSManager

mgr = TLSManager(certs_dir="./certs")
ca_key, ca_cert = mgr.setup_ca()
print("✓ CA certificate generated: certs/ca.crt")

nodes = [
    ("lock-node-1", "lock-node-1"),
    ("lock-node-2", "lock-node-2"),
    ("lock-node-3", "lock-node-3"),
    ("queue-node-1", "queue-node-1"),
    ("queue-node-2", "queue-node-2"),
    ("queue-node-3", "queue-node-3"),
    ("cache-node-1", "cache-node-1"),
    ("cache-node-2", "cache-node-2"),
    ("cache-node-3", "cache-node-3"),
    ("pbft-node-1", "pbft-node-1"),
    ("pbft-node-2", "pbft-node-2"),
    ("pbft-node-3", "pbft-node-3"),
    ("pbft-node-4", "pbft-node-4"),
]

for node_id, host in nodes:
    mgr.generate_node_cert(node_id, host)
    print(f"✓ Certificate generated: certs/{node_id}.crt")

print("\nAll certificates generated in ./certs/")
EOF
