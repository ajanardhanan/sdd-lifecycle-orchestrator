#!/usr/bin/env bash
set -euo pipefail

echo "[Boot] Starting Temporal Server (gRPC :7233, Web UI :8233 at /temporal-ui)..."
temporal server start-dev \
  --ip 127.0.0.1 \
  --port 7233 \
  --ui-ip 127.0.0.1 \
  --ui-port 8233 \
  --ui-public-path /temporal-ui \
  --ui-disable-news-fetch \
  --search-attribute EpicKey=Keyword \
  --search-attribute CurrentPhase=Keyword \
  --search-attribute PendingGate=Keyword \
  --search-attribute Owner=Keyword &

echo "[Boot] Waiting for Temporal gRPC (:7233)..."
for i in $(seq 1 30); do
  if node -e "const net=require('net');const s=net.connect(7233,'127.0.0.1',()=>{s.end();process.exit(0)});s.on('error',()=>process.exit(1));" 2>/dev/null; then
    echo "[Boot] Temporal gRPC ready!"
    break
  fi
  sleep 1
done

echo "[Boot] Starting Temporal Worker (sdd-lifecycle)..."
node dist/worker.js &

if [ "${SEED_DEMO_EPICS:-true}" = "true" ]; then
  (
    sleep 6
    echo "[Boot] Seeding Book Library epics LIB-201 (full A->K) and LIB-202 (paused at Gate G1)..."
    node dist/run-demo.js || true
  ) &
fi

echo "[Boot] Starting SDD Traceability Console + /temporal-ui proxy on port ${PORT:-8080}..."
exec node dist/console-server.js
