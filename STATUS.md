# Helios — STATUS

Mirrors the P13 section of `claude/MASTER.md`.

- **Stage:** core loop done; claims match code; auth/TLS and WAL group commit added
- **Last update:** 2026-12-08
- **Branch:** `feature/p13-production` — PR #1 open against `main`, not merged

## Done so far

**2026-12-08 audit.** Five public claims did not match the source:

| Claim | Where | Reality in code |
| --- | --- | --- |
| `without(...)` aggregation | README | parser returned `"without is not supported in this subset; use by"` |
| vector/scalar + vector/vector arithmetic | README, CV_BULLETS.md | no `BinaryExpr` node existed |
| jump-hash routing | repo About line | zero occurrences in any `.go` file |
| background compaction | context docs | `CompactL0` called only by `POST /api/v1/compact` |
| `-l0-compaction-threshold`, `-max-levels`, `-wal-sync-mode`, `-wal-sync-interval`, `-grpc-addr` | `internal/config` | parsed, validated, read by nothing |

**Built rather than deleted** (4 commits plus a lint fix):

1. `internal/promql` — `without(...)` with a `HasWithout` flag, since `without ()`
   is legal and keeps every label, which a nil slice cannot express. Binary
   arithmetic via precedence climbing: scalar/scalar, scalar/vector with operand
   order preserved, one-to-one vector/vector matching on the full label set.
   Unmatched series drop; many-to-one raises; results drop the metric name.
   Parenthesised grouping; unary minus now works on vectors.
2. `internal/engine` — `MaybeCompactL0` plus a background loop on the new
   `-compaction-check-interval`, making `-l0-compaction-threshold` real.
   Removed `-max-levels` and `-grpc-addr` (no levels, no gRPC server).
3. `internal/wal` — group commit. Per-append durability unchanged; only the
   fsync count differs.
4. `internal/api/auth.go` — bearer auth with `none`/`write`/`all` scopes,
   constant-time compare, optional TLS 1.2+, request-body cap, security
   headers. Off by default.
5. `.golangci.yml` + two code fixes — the lint job had been failing on `main`.

**Bug found by a test, not by review.** `Truncate` resets the sequence counter,
so a group-commit waiter blocked on a pre-truncate sequence could never be
satisfied: it would become the syncer and issue an fsync on every pass, forever.
The concurrent-truncate test hung on it. Fixed with an epoch; such waiters now
get `ErrTruncated`.

**Fixture bug.** The PromQL compliance fixture engine ignored label matchers
entirely, so every selector behaved like a bare metric name and hid real
differences between queries. Now applies them.

## Measured 2026-12-08

WAL append, 2 vCPU Intel Xeon @ 2.10GHz / Linux, 100-sample batches:

| concurrent writers | `immediate` | `group` | gain |
| --- | --- | --- | --- |
| 1 | 259,804 samples/sec | 378,545 samples/sec | 1.5x |
| 16 | 318,651 samples/sec | 2,599,484 samples/sec | 8.2x |
| 64 | 312,736 samples/sec | 3,812,402 samples/sec | 12.2x |

Single-writer is flat by construction: nothing to coalesce with.

Suite: 122 test and benchmark functions across 15 packages; `gofmt` clean,
`go vet` clean, all green under `-race`. End-to-end smoke against a built
binary: probes open without credentials, write 401s without and with a wrong
token, 204s with the right one, background compaction merged 3 SSTables into 1
unprompted, security headers present.

**Not measured:** end-to-end HTTP ingest after group commit. The old
166 samples/sec figure is pre-group-commit, single-threaded, and from a
different machine. README and `CV_BULLETS.md` both flag it as not for reuse.

## Next step

1. Vyshu edits the repo **About** line. It still advertises jump-hash routing,
   which exists nowhere in the code, and it is the first thing a reader sees.
   Suggested: *"Time-series database in Go: WAL + LSM storage, Gorilla
   compression, inverted label index, PromQL subset, EWMA anomaly detection,
   optional 3-node Raft replication."*
2. Decide how this branch relates to `develop`, which a parallel session
   advanced at 22:13 UTC on 2026-12-08 with overlapping PromQL work (see Open
   questions).
3. Re-run the TSBS end-to-end benchmark on her Mac and replace the stale figure.
4. Merge PR #1 once CI is green.

## Open questions

- **`develop` has conflicting work.** Commit `6e2d2c0`, merged as `349946d`,
  implements `without()`, binary arithmetic and background compaction too, and
  additionally removes `-shard-count` and `-log-level`. It does **not** update
  `internal/promql/compliance/compliance_test.go`, so `develop`'s CI is red on
  the two tests that assert those features are unsupported. It also removes
  `-wal-sync-mode` outright rather than implementing group commit. This branch
  came off `main`, so the two diverge. Needs a decision before either merges.
- Raft peer traffic is unencrypted. mTLS is the fix; not built.
- Auth is one bearer token with route scopes, not users or roles.
- Compaction is a single full L0 merge, not levelled or tiered.

## Demo command

```
go test -race ./...
go test -run '^$' -bench BenchmarkAppend -benchtime=2s ./internal/wal/

go build ./cmd/helios
./helios -data-dir ./data -http-addr 127.0.0.1:8080 \
         -auth-scope write -auth-token "$(openssl rand -hex 24)" \
         -l0-compaction-threshold 2 -compaction-check-interval 10s
```
