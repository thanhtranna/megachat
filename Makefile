.PHONY: all build-all build-go build-rust test test-integration bench bench-service lint tidy run-local dev-up dev-down dev-logs deploy-staging deploy-production load-test load-test-full migrate clean help deploy-local docker-build-local local-status local-logs local-forward deploy-local-down

help: ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}' | \
		sort; \
	echo ""; \
	echo "  Usage: make <target>  [svc=<service>]"; \
	echo "  Example: make bench-service svc=gateway"

# === Build ===

build-all: build-go build-rust ## Build all Go and Rust services

build-go: ## Build all Go service binaries (linux)
	@echo "=== Building Go services ==="
	CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o bin/gateway ./cmd/gateway
	CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o bin/chat-service ./cmd/chat-service
	CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o bin/presence-service ./cmd/presence-service
	CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o bin/push-service ./cmd/push-service

build-rust: ## Build all Rust service binaries (release)
	@echo "=== Building Rust services ==="
	cd rust-services/presence && cargo build --release
	cd rust-services/push && cargo build --release

# === Docker ===

docker-build: ## Build all Docker images
	docker build --build-arg SERVICE=gateway -f deployments/docker/Dockerfile -t megachat/gateway:latest .
	docker build --build-arg SERVICE=chat-service -f deployments/docker/Dockerfile -t megachat/chat-service:latest .
	docker build --build-arg SERVICE=presence-service -f deployments/docker/Dockerfile -t megachat/presence-service:latest .
	docker build --build-arg SERVICE=push-service -f deployments/docker/Dockerfile -t megachat/push-service:latest .

docker-push: ## Push all Docker images to registry
	docker push megachat/gateway:latest
	docker push megachat/chat-service:latest
	docker push megachat/presence-service:latest
	docker push megachat/push-service:latest

# === Development ===

run-local: ## Start infra + all services locally (one command)
	./run-local.sh

tidy: ## Run go mod tidy
	go mod tidy

infra-up: ## Start infrastructure only (NATS, ScyllaDB, Redis, MinIO, Grafana, Jaeger)
	docker compose -f deployments/docker/docker-compose.infra.yml up -d

infra-down: ## Stop and remove infrastructure containers and volumes
	docker compose -f deployments/docker/docker-compose.infra.yml down -v

dev-up: ## Start full stack (all services containerized) via Docker Compose
	docker compose -f deployments/docker/docker-compose.yml up -d
	@echo "=== Services starting ==="
	@echo "Gateway:    http://localhost:8080"
	@echo "Chat:       http://localhost:8081"
	@echo "Presence:   http://localhost:8082"
	@echo "Push:       http://localhost:8083"
	@echo "Grafana:    http://localhost:3000 (admin/admin)"
	@echo "Jaeger:     http://localhost:16686"
	@echo "NATS Mon:   http://localhost:8222"
	@echo "MinIO:      http://localhost:9001 (megachat/megachat123)"

dev-down: ## Stop full stack and remove volumes
	docker compose -f deployments/docker/docker-compose.yml down -v

dev-logs: ## Tail logs from all Docker Compose services
	docker compose -f deployments/docker/docker-compose.yml logs -f

# === Testing ===

test: ## Run all unit tests with race detector
	go test ./... -race -cover -count=1 -timeout 60s

bench: ## Run Go benchmarks across all internal packages
	go test -bench=. -benchmem -count=3 ./internal/...

bench-service: ## Run benchmarks for a single service  (svc=gateway|chat|presence|push)
	go test -bench=. -benchmem -count=3 ./internal/$(svc)/...

test-integration: ## Run integration tests (requires running infra)
	go test ./tests/integration/... -race -tags=integration -count=1 -timeout 180s

lint: ## Run golangci-lint and cargo clippy
	golangci-lint run ./...
	cd rust-services/presence && cargo clippy -- -D warnings
	cd rust-services/push && cargo clippy -- -D warnings

# === Load Testing ===

load-test: ## Set ROOM_IDS to existing rooms for loadtest-user; quick k6 load test (100 VUs, 2 min)
	@TOKEN=$$(curl -s "http://localhost:8080/api/v1/token?user_id=loadtest-user&username=loadtest" \
		| grep -o '"access_token":"[^"]*"' | cut -d'"' -f4); \
	if [ -z "$$TOKEN" ]; then echo "ERROR: could not fetch token — is the gateway running?"; exit 1; fi; \
	echo "Token acquired, starting k6..."; \
	JWT_TOKEN=$$TOKEN ROOM_IDS="$(ROOM_IDS)" k6 run --vus 100 --duration 2m tests/load/chat_load_test.js

load-test-full: ## Set ROOM_IDS to existing rooms for loadtest-user; full-scale k6 load test (5000 VUs, 10 min)
	@TOKEN=$$(curl -s "http://localhost:8080/api/v1/token?user_id=loadtest-user&username=loadtest" \
		| grep -o '"access_token":"[^"]*"' | cut -d'"' -f4); \
	if [ -z "$$TOKEN" ]; then echo "ERROR: could not fetch token — is the gateway running?"; exit 1; fi; \
	echo "Token acquired, starting k6..."; \
	JWT_TOKEN=$$TOKEN ROOM_IDS="$(ROOM_IDS)" k6 run --vus 5000 --duration 10m tests/load/chat_load_test.js
# 	k6 run --vus 5000 --duration 10m tests/load/chat_load_test.js

# === Database ===

migrate: ## Run ScyllaDB schema migrations against localhost
	chmod +x scripts/migrate.sh
	./scripts/migrate.sh localhost

# === Deployment ===

deploy-staging: ## Deploy to Kubernetes staging environment
	kubectl apply -k deployments/k8s/overlays/staging

deploy-production: ## Deploy to Kubernetes production (prompts for confirmation)
	@echo "=== Deploying to PRODUCTION ==="
	@read -p "Are you sure? [y/N] " confirm; \
	if [ "$$confirm" = "y" ]; then \
		kubectl apply -k deployments/k8s/overlays/production; \
	fi

# === Local Kubernetes (single node: OrbStack / Docker Desktop / minikube / kind) ===

deploy-local: docker-build-local ## Build images + deploy the full stack to local k8s, then migrate
	@echo "=== Applying overlays/local ==="
	kubectl apply -k deployments/k8s/overlays/local
	@echo "=== Waiting for infrastructure (nats, redis, scylladb) ==="
	kubectl -n megachat rollout status statefulset/nats --timeout=180s
	kubectl -n megachat rollout status statefulset/redis --timeout=180s
	kubectl -n megachat rollout status statefulset/scylladb --timeout=300s
	@echo "=== Running ScyllaDB schema migration ==="
	kubectl -n megachat delete job megachat-migrate --ignore-not-found
	kubectl -n megachat apply -f deployments/k8s/overlays/local/migrate-job.yaml
	kubectl -n megachat wait --for=condition=complete job/megachat-migrate --timeout=180s
	@echo "=== Waiting for services ==="
	kubectl -n megachat rollout status deployment/gateway --timeout=180s
	kubectl -n megachat rollout status deployment/chat-service --timeout=300s
	kubectl -n megachat rollout status deployment/presence-service --timeout=180s
	kubectl -n megachat rollout status deployment/push-service --timeout=180s
	@echo ""
	@echo "=== megachat is running on local k8s ==="
	@kubectl -n megachat get pods
	@echo ""
	@echo "Expose the gateway:  make local-forward   (or kubectl -n megachat port-forward svc/gateway 8080:80)"

docker-build-local: ## Build :local images for all Go services (native arch, used by deploy-local)
	docker build --build-arg SERVICE=gateway          -f deployments/docker/Dockerfile -t megachat/gateway:local .
	docker build --build-arg SERVICE=chat-service     -f deployments/docker/Dockerfile -t megachat/chat-service:local .
	docker build --build-arg SERVICE=presence-service -f deployments/docker/Dockerfile -t megachat/presence-service:local .
	docker build --build-arg SERVICE=push-service     -f deployments/docker/Dockerfile -t megachat/push-service:local .
	docker build --build-arg SERVICE=migrate          -f deployments/docker/Dockerfile -t megachat/migrate:local .

local-status: ## Show local k8s pods and services
	kubectl -n megachat get pods,svc

local-logs: ## Tail logs for one service  (svc=gateway|chat-service|presence-service|push-service)
	kubectl -n megachat logs -f -l app=$(or $(svc),gateway) --tail=100

local-forward: ## Port-forward the gateway to http://localhost:8080
	kubectl -n megachat port-forward svc/gateway 8080:80

deploy-local-down: ## Tear down the local k8s deployment (deletes the megachat namespace)
	kubectl delete -k deployments/k8s/overlays/local --ignore-not-found

# === Cleanup ===

clean: ## Remove build artifacts (bin/, Rust target/)
	rm -rf bin/
	cd rust-services/presence && cargo clean
	cd rust-services/push && cargo clean

.PHONY: integration-up integration-down
integration-up: ## Start isolated integration dependencies on ports 14222, 16379, 19042
	docker compose -p megachat-integration -f tests/integration/compose.yml up -d --wait --wait-timeout 240

integration-down: ## Remove only the isolated integration-test containers and volumes
	docker compose -p megachat-integration -f tests/integration/compose.yml down -v

.PHONY: test-chaos fuzz
# Chaos only targets the explicitly named isolated integration Compose project.
test-chaos: ## Inject Redis/Scylla outages and kill/restart a temporary gateway
	MEGACHAT_CHAOS=1 go test ./tests/integration/... -race -tags=integration -count=1 -timeout 240s -v

fuzz: ## Run bounded fuzz campaigns (override FUZZ_TIME, default 5s per target)
	go test ./internal/common/auth -run '^$$' -fuzz '^FuzzAccessToken$$' -fuzztime=$(or $(FUZZ_TIME),5s) -parallel=2
	go test ./internal/gateway/handler -run '^$$' -fuzz '^FuzzSendPayload$$' -fuzztime=$(or $(FUZZ_TIME),5s) -parallel=2
	go test ./internal/chat/repository -run '^$$' -fuzz '^FuzzCursor$$' -fuzztime=$(or $(FUZZ_TIME),5s) -parallel=2
	go test ./internal/chat/repository -run '^$$' -fuzz '^FuzzBucket$$' -fuzztime=$(or $(FUZZ_TIME),5s) -parallel=2
	go test ./internal/chat/repository -run '^$$' -fuzz '^FuzzHistoryMerge$$' -fuzztime=$(or $(FUZZ_TIME),5s) -parallel=2
