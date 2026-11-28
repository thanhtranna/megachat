# Contributing to MegaChat

Thanks for your interest in contributing! This guide covers how to build, test,
and submit changes.

## Prerequisites

| Tool                      | Version  | Notes                                                                  |
| ------------------------- | -------- | ---------------------------------------------------------------------- |
| Go                        | 1.25+    | Go services (`gateway`, `chat-service`, `presence`, `push`, `migrate`) |
| Rust                      | stable   | Rust service variants under `rust-services/`                           |
| Docker                    | 24+      | Local infra and container builds                                       |
| kubectl + a local cluster | optional | For `make deploy-local` (OrbStack / Docker Desktop / minikube / kind)  |
| golangci-lint, k6         | optional | Linting and load tests                                                 |

## Getting started

```sh
# Run the whole stack locally (Docker Compose)
make run-local            # infra + all services, one command
make dev-up               # full stack, containerized
make dev-down

# Or deploy to a local Kubernetes cluster
make deploy-local         # build images, apply overlay, migrate schema
make local-status
make deploy-local-down
```

Run `make help` to list every target.

## Build, test, lint

```sh
make build-all            # build Go + Rust binaries
make test                 # Go unit tests with the race detector
make lint                 # golangci-lint + cargo clippy -D warnings

# Rust services
cd rust-services/presence && cargo test && cargo clippy -- -D warnings
cd rust-services/push     && cargo test && cargo clippy -- -D warnings

# Integration tests (spins up real NATS/Redis/ScyllaDB)
make integration-up
make test-integration
make integration-down
```

Please make sure `make test` and `make lint` pass before opening a PR — CI runs
the same checks (plus bounded fuzzing and chaos integration tests).

## Pull requests

1. Branch from `main` (e.g. `feat/room-reactions`, `fix/gateway-drain`).
2. Keep changes focused; update docs and tests alongside code.
3. Ensure the full CI pipeline is green.
4. Open a PR against `main` and fill out the template.

## Commit messages

This project uses [Conventional Commits](https://www.conventionalcommits.org/):

```
<type>(<scope>): <summary>

feat(chat):     a new feature
fix(gateway):   a bug fix
perf(push):     a performance improvement
chore:          tooling/CI/deps
docs:           documentation only
test:           tests only
refactor:       no behaviour change
```

Scopes typically map to a service: `gateway`, `chat`, `presence`, `push`,
`security`, or `infra`.

## Code style

- **Go:** `gofmt` / `goimports`; keep it idiomatic and pass `golangci-lint`.
- **Rust:** `cargo fmt`; no `clippy` warnings (`-D warnings`).
- Prefer small, reviewable changes with clear names over clever one-liners.

## Reporting bugs and vulnerabilities

- Bugs: open an issue using the bug report template.
- Security vulnerabilities: **do not** open a public issue — see
  [SECURITY.md](SECURITY.md).
