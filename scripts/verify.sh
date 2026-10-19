#!/usr/bin/env bash
# gofmt + vet + race tests against real Postgres, inside a Go container (WSL Docker).
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose up -d --wait
# quorum, conveyor, relay and throttle are local replaces, so their trees are mounted too.
docker run --rm --network host \
  -v "$PWD:/src/settle" \
  -v "$PWD/../quorum:/src/quorum:ro" \
  -v "$PWD/../conveyor:/src/conveyor:ro" \
  -v "$PWD/../relay:/src/relay:ro" \
  -v "$PWD/../throttle:/src/throttle:ro" \
  -v settle_go_mod:/go/pkg/mod \
  -v settle_go_build:/root/.cache/go-build \
  -w /src/settle \
  -e "DATABASE_URL=postgres://settle:settle@127.0.0.1:${SETTLE_POSTGRES_PORT:-55435}/settle?sslmode=disable" \
  -e CGO_ENABLED=1 -e GOFLAGS=-buildvcs=false -e "COUNT=${COUNT:-1}" \
  golang:1.27.2 \
  bash -c 'go version && f=$(gofmt -l .) && { [ -z "$f" ] || { echo "gofmt: $f"; exit 1; }; } && go vet ./... && go test -race -count=${COUNT:-1} ./...'
