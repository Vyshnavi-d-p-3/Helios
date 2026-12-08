# Helios

Helios is a time-series database written in Go (single-node by default; optional 3-node Raft replication).
It implements WAL + memtable + SSTable storage, Gorilla compression, label-postings filtering,
Prometheus-compatible write/read endpoints, a practical PromQL subset, and streaming EWMA anomaly detection.

Every feature line below names the package that implements it. If a line and the
code disagree, the code is right and the line is a bug.

## Why this exists

Helios is a systems portfolio project focused on "core TSDB mechanics over platform polish":
durable ingestion, compressed persistence, filterable query path, and measurable runtime behavior.
The goal is for every claim in this README to map to concrete code and repeatable commands.

## Architecture

- **WAL** (`internal/wal`): framed binary records, length prefix + CRC32C (Castagnoli) per record, replayed on boot. Two sync modes, both of which return only once the record is durable — see *Durability* below.
- **Memtable** (`internal/memtable`): skiplist write buffer with a posting index for label scans. Frozen memtables are flushed to SSTables by a background goroutine; a saturated flush queue applies write backpressure (`-max-frozen-memtables`).
- **SSTable v2** (`internal/sstable`): Gorilla-compressed points (`pkg/gorilla`, `pkg/bitstream`), per-label-value postings delta-encoded with uvarints, and a label-value index, behind a fixed 16-byte trailer.
- **Read path** (`internal/engine`, `internal/selector`): postings intersected smallest-first, merged across SSTables, frozen memtables and the active memtable, with later layers winning per timestamp.
- **Block cache** (`internal/blockcache`): LRU over decoded sample blocks, bounded by `-block-cache-max-samples`, with hit/miss counters on `/metrics`.
- **Cardinality control** (`internal/engine/cardinality.go`): per-metric series cap (`-max-series-per-metric`); writes past it are rejected with a clear error rather than growing the series set without bound.
- **Compaction** (`internal/engine/compact_l0.go`): merges all on-disk SSTables into one. Runs in the background once the SSTable count reaches `-l0-compaction-threshold`, checked every `-compaction-check-interval`; `POST /api/v1/compact` forces one regardless. There are no levels — this is a single L0 merge, not tiered or levelled compaction.
- **Retention** (`internal/engine/retention.go`): drops SSTables whose newest sample is older than `-retention-period`, on a background timer plus a manual endpoint.
- **Anomaly path** (`internal/anomaly`): per-series EWMA (fast alpha for z-scores, slow alpha for drift) in a registry bounded by LRU eviction and stale-TTL pruning, with an SSE stream for high-z-score events.
- **Optional clustering** (`internal/cluster`): hashicorp Raft with leader forwarding on `POST /api/v1/write`, a `BatchingFSM`, FSM snapshots that hardlink immutable SSTables (copy fallback) and stream the memtable, and Bolt-backed Raft logs. Enable with `-peers` and/or `-bootstrap`.
- **Security** (`internal/api/auth.go`): optional bearer-token auth with `none`/`write`/`all` scopes, optional TLS, a request-body cap, and security headers. Off by default; see *Security* below.
- **Observability** (`internal/api/metrics.go`): `/metrics`, health/readiness probes, `/livez`, and a status endpoint.

## Durability

Every `Append` returns only after its own record is fsynced, in both sync modes.
They differ only in how many fsyncs that costs:

- `-wal-sync-mode immediate` issues one fsync per append.
- `-wal-sync-mode group` (default) is group commit: the syncer captures the
  buffered high-water mark, flushes under the lock, then releases the lock
  across the fsync so later writers keep buffering. One fsync then covers
  everything that queued behind the previous one.

Group commit changes throughput under concurrency, not the crash guarantee. A
single writer sees little difference, because there is no second append to
coalesce with.

## Performance

Two different things are measured here, on two different machines. Neither is a
substitute for the other.

**WAL append, measured 2026-12-08** on a 2 vCPU Intel Xeon @ 2.10GHz, Linux,
batches of 100 samples (`go test -bench BenchmarkAppend ./internal/wal/`):

| concurrent writers | `immediate` | `group` | gain |
| ------------------ | ----------- | ------- | ---- |
| 1                  | 259,804 samples/sec | 378,545 samples/sec | 1.5x |
| 16                 | 318,651 samples/sec | 2,599,484 samples/sec | 8.2x |
| 64                 | 312,736 samples/sec | 3,812,402 samples/sec | 12.2x |

**End-to-end ingest over HTTP**, previously measured on a `darwin/arm64` laptop:
166 samples/sec for 1,000 series, p50 23ms / p99 45ms. That run predates group
commit and was single-threaded through the HTTP path, so it measures one fsync
plus one round trip per request rather than the storage engine's capacity. It
needs re-running before it means anything; the TSBS tooling below is how.

To regenerate workload numbers:

```
# Start Helios in one terminal
go run ./cmd/helios -http-addr :8080 -data-dir ./tmp/helios-bench

# Generate + load TSBS data in another terminal
chmod +x bench/tsbs/load_helios.sh
SCALE=100 TARGET=http://127.0.0.1:8080/api/v1/write ./bench/tsbs/load_helios.sh

# Query latency run
go run ./bench/tsbs/cmd/query_benchmark -target http://127.0.0.1:8080 -queries 1000
```

## Security

Off by default, so an existing local setup is unaffected until you opt in.

```
# Protect ingest and admin routes; reads and /metrics stay open
./helios -auth-scope write -auth-token "$(openssl rand -hex 24)"

# Protect everything except /livez, /-/healthy, /-/ready, /healthz
./helios -auth-scope all -auth-token "$(openssl rand -hex 24)" \
         -tls-cert server.pem -tls-key server-key.pem
```

- `-auth-scope write` covers `POST /api/v1/write`, `/flush`, `/compact`,
  `/retention` and `POST /cluster/join`. `all` additionally covers reads,
  metadata, `/metrics` and the anomaly stream.
- Probe endpoints are never protected, so container health checks work without
  a credential.
- Startup fails if a scope is set without a token, or if the token is under 16
  characters. It warns if you bind a non-loopback address with auth off, or
  would send a token over plaintext HTTP.
- `-max-request-bytes` (default 8MiB) caps any request body.
- Raft peer traffic is **not** encrypted. For a real deployment, keep peers on a
  private network.

## API surface

Write:
- `POST /api/v1/write` (JSON or Prometheus remote_write payloads)

Read:
- `GET /api/v1/query`
- `GET /api/v1/query_range`
- `POST /api/v1/read` (Prometheus remote_read)

Metadata + ops:
- `GET /api/v1/labels`
- `GET /api/v1/label/{name}/values`
- `GET /api/v1/series`
- `POST /api/v1/flush`
- `POST /api/v1/compact`
- `POST /api/v1/retention`
- `GET /api/v1/status`
- `GET /metrics`
- `GET /-/healthy`
- `GET /-/ready`
- `GET /livez` (process up; suitable for minimal container healthchecks)

Cluster (only when `-bootstrap` and/or `-peers` is set):
- `GET /cluster/leader` — Raft leader id and role
- `POST /cluster/join` — leader-only; JSON `{"id","address"}` to add a voter at runtime

Anomaly detection:
- `GET /api/v1/anomalies` (SSE stream)

## Testing

```
go vet ./...
go test -race ./...
go test -bench BenchmarkAppend ./internal/wal/
```

122 test and benchmark functions across 15 packages. CI (`.github/workflows/ci.yml`)
runs vet, build, the suite under `-race`, a coverage pass, and golangci-lint with
12 linters including `gosec` and `errcheck`.

## PromQL subset

Implemented subset includes:
Implemented in `internal/promql` (hand-rolled lexer, recursive-descent parser, evaluator):

- selectors with label matchers (`=`, `!=`, `=~`, `!~`)
- range selectors (`metric[5m]`)
- range functions: `rate`, `irate`, `increase`, `avg_over_time`, `sum_over_time`,
  `min_over_time`, `max_over_time`, `count_over_time`, `stddev_over_time`
- aggregations `sum`, `avg`, `min`, `max`, `count`, with `by (...)` or `without (...)`
- binary arithmetic `+`, `-`, `*`, `/` between two scalars, between a scalar and a
  vector, and one-to-one between two vectors matched on their full label set
  (unmatched series drop out; a result loses its metric name)
- parenthesised grouping and unary minus

Not implemented, and the parser says so rather than guessing: comparison and set
operators (`==`, `>`, `and`, `or`, `unless`), `%` and `^`, `on()`/`ignoring()`/
`group_left`/`group_right`, subqueries (`[5m:30s]`), histogram functions, `offset`
and `@`. `docs/COMPLIANCE.md` lists what the compliance tests pin down.

## What is intentionally out of scope

- Sharded multi-tenant clusters beyond a single Raft group. There is no shard
  router and no hash-based routing: one Raft group holds all data.
- Levelled or tiered compaction. Compaction is a single full L0 merge.
- Full PromQL language compliance (see the subset above).
- Multi-tenancy and per-tenant isolation.
- Encrypted Raft transport. The HTTP API supports TLS; Raft peer traffic does not.
- Authorization. Auth is a single bearer token with route scopes, not users,
  roles or per-metric permissions.

## Running locally

```bash
go build ./cmd/helios
./helios -data-dir ./data -http-addr :8080
```

### Optional: 3-node Raft (Docker Compose)

From `deployments/` (needs a one-time `docker compose build`):

```bash
cd deployments
docker compose up --build
```

Quick checks (containers healthy): `chmod +x smoke_cluster.sh && ./smoke_cluster.sh` from `deployments/` (hits `/livez` and `/cluster/leader` on ports 8080–8082).

Environment highlights: `HELIOS_RAFT_ADDR` (advertised host:port for Raft TCP), `HELIOS_PEERS` (comma-separated `id=host:raftport` or `id@host:raft:http`), `HELIOS_BOOTSTRAP=true` only on the seed node, `HELIOS_RAFT_DIR` for persistent Raft logs (separate from TSDB `HELIOS_DATA_DIR`). Writes to any node are forwarded to the Raft leader’s HTTP endpoint.

## Documents

- `CRITICAL_REVIEW.md`
- `REVISED_PLAN.md`
- `docs/LABEL_INDEX_DESIGN.md`
- `RAFT_BOOTSTRAP_FIX.md` (bootstrap notes; ADR **`docs/adr/0005-raft-replication.md`** is canonical)
- `docs/BRANCHING.md`
- `docs/DEMO.md`
- `docs/distribution/` — blog draft, demo script, LinkedIn / Show HN templates, CV bullets, interview prep
- `docs/adr/`
