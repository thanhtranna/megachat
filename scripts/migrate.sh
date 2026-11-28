#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export SCYLLA_HOSTS="${1:-${SCYLLA_HOSTS:-localhost:9042}}"
exec go run ./cmd/migrate
