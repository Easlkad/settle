#!/usr/bin/env bash
# Runs settle locally: three ledger nodes, each under its own supervisor
# (quorum supervise, from ../quorum), and settle with its panel on
# http://localhost:8089. The database is the dev one (docker compose up -d).
# Ctrl-C stops everything.
#
#   scripts/dev.sh [data-dir]
set -euo pipefail
cd "$(dirname "$0")/.."
data=${1:-$(mktemp -d)}
bin=$data/bin
mkdir -p "$bin"
exe=""
case "$(go env GOOS)" in windows) exe=.exe ;; esac
(cd ../quorum && go build -o "$bin/quorum$exe" ./cmd/quorum)
go build -o "$bin/settle$exe" ./cmd/settle

export QUORUM_TOKEN=dev-token SETTLE_LEDGER_TOKEN=dev-token
export DATABASE_URL=${DATABASE_URL:-postgres://settle:settle@127.0.0.1:55435/settle?sslmode=disable}
peers="1=http://127.0.0.1:7301,2=http://127.0.0.1:7302,3=http://127.0.0.1:7303"
pids=()
cleanup() {
  kill "${pids[@]}" 2>/dev/null || true
  # A killed supervisor leaves its node running on Windows.
  if [ -n "$exe" ]; then taskkill //F //IM "quorum$exe" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT INT TERM
for id in 1 2 3; do
  "$bin/quorum$exe" supervise -admin "127.0.0.1:740$id" -kill-delay 6s -- \
    -id "$id" -peers "$peers" -listen "127.0.0.1:730$id" -data "$data/node$id" -service ledger >"$data/node$id.log" 2>&1 &
  pids+=($!)
done
"$bin/settle$exe" -addr 127.0.0.1:8089 -ledger "$peers" \
  -ledger-admin "1=http://127.0.0.1:7401,2=http://127.0.0.1:7402,3=http://127.0.0.1:7403" \
  -reconcile-cooldown "${RECONCILE_COOLDOWN:-10s}" -fault-cooldown "${FAULT_COOLDOWN:-30s}" \
  -session-limit "${SESSION_LIMIT:-5}" 2>"$data/settle.log" &
pids+=($!)
echo "settle on http://localhost:8089, logs in $data"
wait
