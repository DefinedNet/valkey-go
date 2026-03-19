# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

valkey-go is a fast Golang client for Valkey/Redis with auto-pipelining, client-side caching, and RESP3 support. It supports standalone, cluster, and sentinel deployment modes with automatic detection.

## Build & Test Commands

```bash
# Vet all packages
go vet ./...

# Static analysis (install first: go install honnef.co/go/tools/cmd/staticcheck@latest)
staticcheck -checks "all,-ST1000,-ST1003,-ST1012,-ST1016,-ST1020,-ST1021,-U1000" ./...

# Run all tests (requires Docker for integration tests)
./dockertest.sh

# Run unit tests only (no Docker needed)
go test -race -skip 'Integration' ./...

# Run integration tests only (requires Docker)
./dockertest.sh -run 'Integration' $(go list ./...)

# Run a single test
go test -race -run TestName ./...

# Run tests for a subpackage
cd valkeycompat && ../dockertest.sh $(go list ./...)

# Generate command builders from JSON specs
go generate
```

Go version requirement: 1.24.9+

## Architecture

### Core Client Hierarchy

The main abstraction is the `Client` interface in [valkey.go](valkey.go), which extends `CoreClient`. Three implementations handle different deployment modes:
- **singleClient** ([client.go](client.go)) - standalone single-node
- **clusterClient** ([cluster.go](cluster.go)) - cluster mode with hash slot routing
- **sentinelClient** ([sentinel.go](sentinel.go)) - sentinel HA with failover

Mode is auto-detected from the server response to `InitAddress` in `ClientOption`.

### Auto-Pipelining

The key performance feature. Multiple concurrent `Do()` calls from different goroutines are automatically batched into a single network round-trip. Implemented via:
- [pipe.go](pipe.go) - pipeline implementation with write/read loops
- [mux.go](mux.go) - connection multiplexing and routing
- [ring.go](ring.go) - ring buffer queue (default, lock-free via atomics)

### Command Builder (Generated Code)

Commands are built via a fluent type-safe builder accessed through `client.B()`. The builders in [internal/cmds/](internal/cmds/) are **auto-generated** from JSON definitions in [hack/cmds/](hack/cmds/) — do not edit generated files directly. The generator is [hack/cmds/gen.go](hack/cmds/gen.go).

### Client-Side Caching

Opt-in via `DoCache(cmd, ttl)`. Uses server-assisted invalidation over RESP3 push messages with an LRU eviction policy ([lru.go](lru.go), [cache.go](cache.go)).

### Response Types

[message.go](message.go) defines `ValkeyMessage` — the response container with type-safe parsers (`ToString()`, `AsInt64()`, `AsMap()`, etc.). `ValkeyError` represents both Redis errors and nil responses.

### Subpackages (independently versioned modules)

| Package | Purpose |
|---------|---------|
| `valkeycompat` | go-redis compatibility adapter |
| `valkeyaside` | Cache-aside pattern |
| `valkeyhook` | Hook system for middleware/interceptors |
| `valkeyotel` | OpenTelemetry instrumentation |
| `valkeylock` | Distributed locking |
| `valkeylimiter` | Rate limiting |
| `valkeyprob` | Probabilistic data structures |
| `valkeyrdma` | RDMA transport (Linux only) |
| `om` | Generic object mapping (hash/JSON) |
| `mock` | Testing mocks |

Each subpackage has its own `go.mod` and is tested independently in CI.

## Testing Conventions

- Unit tests use `gomega` for assertions
- Integration tests are prefixed with `Integration` in test names
- Tests use `gleak` for goroutine leak detection
- The `-race` flag is always used
- CI retries up to 5 times for flaky tests
- Docker Compose ([docker-compose.yml](docker-compose.yml)) provides Valkey, Redis, Sentinel, and Cluster instances for integration tests
