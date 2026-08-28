#!/usr/bin/env sh
set -eu
base_url="${BASE_URL:-http://127.0.0.1:8082}"
for attempt in $(seq 1 30); do
  if curl -fsS "$base_url/health/ready" >/dev/null; then break; fi
  [ "$attempt" = 30 ] && { echo "API is not ready" >&2; exit 1; }
  sleep 2
done
curl -fsS "$base_url/health" | grep -q '"success":true'
curl -fsS "$base_url/health/ready" | grep -q '"status":"ready"'
curl -fsS "$base_url/shop-type/list" | grep -q '"success":true'
echo "E2E smoke test passed: $base_url"
