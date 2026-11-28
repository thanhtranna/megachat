#!/bin/bash
set -euo pipefail

# ===================================================================
# MegaChat — Local Development Runner
# ===================================================================
# Prerequisites:
#   - Docker & Docker Compose
#   - Go 1.22+ (https://go.dev/dl/)
#   - Rust toolchain (https://rustup.rs/)  [optional, for Rust services]
#
# Usage:
#   ./run-local.sh          # Start everything
#   ./run-local.sh infra    # Start only infrastructure
#   ./run-local.sh stop     # Stop everything
#   ./run-local.sh status   # Show running services
# ===================================================================

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
NC='\033[0m'

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${PROJECT_ROOT}/deployments/docker/docker-compose.infra.yml"
PID_DIR="${PROJECT_ROOT}/.pids"

log() { echo -e "${GREEN}[megachat]${NC} $1"; }
warn() { echo -e "${YELLOW}[megachat]${NC} $1"; }
err() { echo -e "${RED}[megachat]${NC} $1"; }

# ---- Stop command ----
stop_all() {
    log "Stopping all services..."

    # Stop Go/Rust processes
    if [ -d "$PID_DIR" ]; then
        for pidfile in "$PID_DIR"/*.pid; do
            if [ -f "$pidfile" ]; then
                pid=$(cat "$pidfile")
                svc=$(basename "$pidfile" .pid)
                if kill -0 "$pid" 2>/dev/null; then
                    log "  Stopping ${svc} (PID: ${pid})"
                    kill "$pid" 2>/dev/null || true
                fi
                rm -f "$pidfile"
            fi
        done
        rmdir "$PID_DIR" 2>/dev/null || true
    fi

    # Stop Docker infra
    docker compose -f "$COMPOSE_FILE" down 2>/dev/null || true
    log "All services stopped."
    exit 0
}

# ---- Status command ----
show_status() {
    echo ""
    log "=== Infrastructure (Docker) ==="
    docker compose -f "$COMPOSE_FILE" ps 2>/dev/null || warn "Docker compose not running"

    echo ""
    log "=== Application Services ==="
    if [ -d "$PID_DIR" ]; then
        for pidfile in "$PID_DIR"/*.pid; do
            if [ -f "$pidfile" ]; then
                pid=$(cat "$pidfile")
                svc=$(basename "$pidfile" .pid)
                if kill -0 "$pid" 2>/dev/null; then
                    echo -e "  ${GREEN}●${NC} ${svc} (PID: ${pid})"
                else
                    echo -e "  ${RED}●${NC} ${svc} (dead)"
                fi
            fi
        done
    else
        warn "No application services running"
    fi
    exit 0
}

# ---- Parse command ----
CMD="${1:-start}"
case "$CMD" in
    stop)    stop_all ;;
    status)  show_status ;;
    infra)   ;;
    start)   ;;
    *)       err "Unknown command: $CMD"; exit 1 ;;
esac

# ---- Pre-flight checks ----
log "Checking prerequisites..."

if ! command -v docker &>/dev/null; then
    err "Docker not found. Install from https://docs.docker.com/get-docker/"
    exit 1
fi

if ! docker info &>/dev/null; then
    err "Docker daemon not running. Please start Docker."
    exit 1
fi

if ! command -v go &>/dev/null; then
    warn "Go not found. Go services won't start. Install from https://go.dev/dl/"
    GO_AVAILABLE=false
else
    GO_VERSION=$(go version | awk '{print $3}' | sed 's/go//')
    log "Go ${GO_VERSION} found"
    GO_AVAILABLE=true
fi

RUST_AVAILABLE=false
if command -v cargo &>/dev/null; then
    RUST_VERSION=$(cargo --version | awk '{print $2}')
    log "Rust/Cargo ${RUST_VERSION} found"
    RUST_AVAILABLE=true
else
    warn "Rust not found. Rust services won't start. Install from https://rustup.rs/"
fi

# ---- Start infrastructure ----
log "Starting infrastructure (Docker)..."
docker compose -f "$COMPOSE_FILE" up -d

log "Waiting for infrastructure to be ready..."
echo -n "  NATS: "
for i in $(seq 1 30); do
    if curl -sf http://localhost:8222/healthz >/dev/null 2>&1; then
        echo -e "${GREEN}ready${NC}"
        break
    fi
    if [ "$i" -eq 30 ]; then echo -e "${RED}timeout${NC}"; fi
    sleep 1
    echo -n "."
done

echo -n "  Redis: "
for i in $(seq 1 30); do
    if docker compose -f "$COMPOSE_FILE" exec -T redis redis-cli ping 2>/dev/null | grep -q PONG; then
        echo -e "${GREEN}ready${NC}"
        break
    fi
    if [ "$i" -eq 30 ]; then echo -e "${RED}timeout${NC}"; fi
    sleep 1
    echo -n "."
done

echo -n "  ScyllaDB: "
for i in $(seq 1 60); do
    if docker compose -f "$COMPOSE_FILE" exec -T scylladb cqlsh -e "describe cluster" >/dev/null 2>&1; then
        echo -e "${GREEN}ready${NC}"
        break
    fi
    if [ "$i" -eq 60 ]; then echo -e "${YELLOW}still starting (may take 60s+)${NC}"; fi
    sleep 2
    echo -n "."
done

# If infra-only mode, stop here
if [ "$CMD" = "infra" ]; then
    echo ""
    log "Infrastructure is running. Start services manually:"
    echo "  cd ${PROJECT_ROOT}"
    echo "  go run ./cmd/gateway"
    echo "  go run ./cmd/chat-service"
    echo "  cd rust-services/presence && cargo run"
    echo "  cd rust-services/push && cargo run"
    echo ""
    log "Dashboard URLs:"
    echo -e "  ${CYAN}Grafana${NC}:    http://localhost:3000  (admin/admin)"
    echo -e "  ${CYAN}Jaeger${NC}:     http://localhost:16686"
    echo -e "  ${CYAN}NATS Mon${NC}:   http://localhost:8222"
    echo -e "  ${CYAN}MinIO${NC}:      http://localhost:9001  (megachat/megachat123)"
    exit 0
fi

# ---- Run DB migrations ----
log "Running ScyllaDB migrations..."
MIGRATION_OK=false
for i in $(seq 1 20); do
    if go run ./cmd/migrate >/dev/null 2>&1; then
        MIGRATION_OK=true
        break
    fi
    sleep 3
    echo -n "."
done
if [ "$MIGRATION_OK" = true ]; then
    log "  Migrations complete"
else
    warn "  Migrations failed after retries — ScyllaDB may not be ready; chat-service will retry on startup"
fi

# ---- Start application services ----
mkdir -p "$PID_DIR"

export ENVIRONMENT=dev
export LOG_LEVEL=debug
export NATS_URLS=nats://localhost:4222
export REDIS_ADDRS=localhost:6379
export SCYLLA_HOSTS=localhost:9042
export SCYLLA_KEYSPACE=megachat
export JWT_SECRET=local-dev-secret-do-not-use-in-production
export INTERNAL_AUTH_TOKEN=local-dev-internal-token-do-not-use-in-production
export OTEL_ENDPOINT=localhost:4317
export MINIO_ENDPOINT=localhost:9000
export MINIO_ACCESS_KEY=megachat
export MINIO_SECRET_KEY=megachat123
export MINIO_BUCKET=megachat-media

if [ "$GO_AVAILABLE" = true ]; then
    log "Starting Gateway on :8080..."
    cd "$PROJECT_ROOT"
    SERVICE_NAME=gateway HTTP_PORT=8080 METRICS_PORT=9091 \
        GW_MAX_CONNECTIONS=10000 GW_RATE_LIMIT_RPS=1000 GW_RATE_LIMIT_BURST=2000 \
        go run ./cmd/gateway &
    echo $! > "$PID_DIR/gateway.pid"
    sleep 1

    log "Starting Chat Service on :8081..."
    SERVICE_NAME=chat-service HTTP_PORT=8081 METRICS_PORT=9191 \
        go run ./cmd/chat-service &
    echo $! > "$PID_DIR/chat-service.pid"
    sleep 1

    log "Starting Presence Service (Go) on :8082..."
    SERVICE_NAME=presence-service HTTP_PORT=8082 METRICS_PORT=9291 \
        go run ./cmd/presence-service &
    echo $! > "$PID_DIR/presence-service.pid"
    sleep 1

    log "Starting Push Service (Go) on :8083..."
    SERVICE_NAME=push-service HTTP_PORT=8083 METRICS_PORT=9391 PUSH_WORKERS=8 \
        go run ./cmd/push-service &
    echo $! > "$PID_DIR/push-service.pid"
    sleep 1
fi

cd "$PROJECT_ROOT"

# ---- Summary ----
echo ""
echo -e "${GREEN}======================================${NC}"
echo -e "${GREEN}  MegaChat is running!${NC}"
echo -e "${GREEN}======================================${NC}"
echo ""
echo -e "  ${CYAN}Application Services:${NC}"
[ "$GO_AVAILABLE" = true ] && echo "    Gateway:          http://localhost:8080"
[ "$GO_AVAILABLE" = true ] && echo "    Gateway WS:       ws://localhost:8080/ws?token=..."
[ "$GO_AVAILABLE" = true ] && echo "    Chat Service:     http://localhost:8081"
[ "$GO_AVAILABLE" = true ] && echo "    Presence Service: http://localhost:8082"
[ "$GO_AVAILABLE" = true ] && echo "    Push Service:     http://localhost:8083"
echo ""
echo -e "  ${CYAN}Infrastructure:${NC}"
echo "    NATS:             nats://localhost:4222"
echo "    NATS Monitor:     http://localhost:8222"
echo "    Redis:            localhost:6379"
echo "    ScyllaDB:         localhost:9042"
echo "    MinIO S3:         http://localhost:9000"
echo "    MinIO Console:    http://localhost:9001  (megachat/megachat123)"
echo ""
echo -e "  ${CYAN}Observability:${NC}"
echo "    Grafana:          http://localhost:3000  (admin/admin)"
echo "    Jaeger:           http://localhost:16686"
echo "    Prometheus:       http://localhost:9090"
echo ""
echo -e "  ${CYAN}Quick Test:${NC}"
echo "    curl http://localhost:8080/health"
echo "    curl http://localhost:8082/health"
echo "    curl http://localhost:8083/health"
echo ""
echo -e "  ${CYAN}Stop:${NC}"
echo "    ./run-local.sh stop"
echo ""

# Wait for any background process
wait
