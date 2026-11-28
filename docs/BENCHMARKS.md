# Measured local baseline

Measured November 12, 2026 on an Apple M2 Pro, 16 GiB RAM, macOS 26.3,
Go 1.26.2, darwin/arm64, GOMAXPROCS 10. Three runs per benchmark, one-second
measurement target per run. Other local services were running; this is a
repeatable development baseline, not an isolated capacity certification.

| Workload                                   |             Range |      Median |              Allocation |
| ------------------------------------------ | ----------------: | ----------: | ----------------------: |
| Validate an HS256 access JWT locally       | 4.224–4.681 µs/op | 4.621 µs/op | 3,376 B; 58 allocations |
| Register and unregister one hub connection | 1.014–1.072 µs/op | 1.023 µs/op | 9,112 B; 11 allocations |

```sh
go test ./internal/common/auth ./internal/gateway/ws -run '^$' \
  -bench '^(BenchmarkValidateToken|BenchmarkHubRegisterUnregister)$' \
  -benchmem -benchtime=1s -count=3
```

[Raw results](benchmarks/microbench.txt) and [environment](benchmarks/environment.txt).

The JWT microbenchmark has no session store attached: it excludes the Redis lookup
now required by deployed services. The hub microbenchmark excludes sockets,
message payloads, NATS, ScyllaDB, and fan-out. Neither establishes end-to-end
throughput, p99 latency, network error rate, or concurrent-connection capacity.
Those measurements are **not yet available**; 500K RPS / 50M DAU remain targets.

The real-dependency integration test verifies correctness, not load capacity. For
a service-level report, record hardware/container limits, replicas, room size,
message size, number of connected clients, send rate, duration, warm-up, p50/p95/p99
latency, error rate, duplicate rate, and persistence/catch-up lag. Use the existing
k6 workload only with provisioned rooms and a current session, and retain its raw
output with the report. Do not infer fleet capacity from these microbenchmarks.
