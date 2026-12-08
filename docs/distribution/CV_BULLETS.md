# CV / portfolio bullets — Helios

Every line here is checkable against the code. Before reusing one, confirm it
still is: a bullet that an interviewer can disprove by opening the repo costs
more than the bullet was ever worth.

Rules this file follows:

- No claim that is not in the code. "Jump-hash routing", "levelled compaction"
  and "multi-shard" are **not** implemented and must not appear.
- Numbers carry the machine they were measured on.
- "Distributed" is accurate only as *optional 3-node replication of a single
  Raft group*. It is not a sharded cluster.

---

**One-line**

Helios — Built a time-series database in Go: LSM storage engine with Gorilla
compression and an inverted label index, a PromQL subset, EWMA anomaly
detection, and optional 3-node Raft replication.
https://github.com/Vyshnavi-d-p-3/Helios

---

**Two-line**

Helios — Time-series database in Go. Custom LSM engine (CRC32C write-ahead log
with group commit, skiplist memtable, Gorilla-compressed SSTables with
per-label-value postings), a hand-written PromQL subset, a bounded EWMA anomaly
registry with an SSE stream, and optional 3-node Raft replication with
hardlinked SSTable snapshots.

https://github.com/Vyshnavi-d-p-3/Helios

---

**Portfolio block**

**Helios — Time-series database (Go)**
Stack: Go 1.23, hashicorp/raft, Bolt-backed Raft logs, Prometheus `prompb`, SSE.

**Repo:** https://github.com/Vyshnavi-d-p-3/Helios

**Highlights:**

- Custom LSM write path: length-prefixed CRC32C write-ahead log, skiplist
  memtable with backpressure on a saturated flush queue, Gorilla-compressed
  SSTables over a hand-written bitstream codec
- Inverted label index: per-label-value posting lists, delta-encoded with
  uvarints on disk, intersected smallest-first so a filtered query costs
  `O(min(|A|,|B|))` instead of scanning every series under a metric
- WAL group commit: one fsync covers every append buffered while the previous
  fsync was in flight, with the per-append durability guarantee unchanged
- PromQL subset written by hand (lexer, recursive-descent parser, evaluator):
  matchers, range selectors, nine range functions, five aggregations with
  `by`/`without`, and binary arithmetic with one-to-one vector matching
- EWMA anomaly detection bounded by LRU and stale-TTL eviction, with an SSE
  stream for high-z-score events
- Optional 3-node Raft replication: batching FSM, follower-to-leader write
  forwarding, snapshots that hardlink immutable SSTables and stream the memtable
- Bearer-token auth with route scopes, optional TLS, request-body caps; config
  refuses to start with a scope set and a blank token

---

**Measured numbers**

Quote the machine with the number, or do not quote the number.

- WAL append throughput, 2 vCPU Intel Xeon @ 2.10GHz / Linux, 100-sample
  batches: group commit sustains **2.60M samples/sec at 16 concurrent writers**
  against **319k** with one fsync per append (**8.2x**); 3.81M vs 313k at 64
  writers (12.2x). Single-writer is roughly flat by construction, which is the
  honest framing — group commit buys concurrency, not single-stream speed.
- 122 test and benchmark functions across 15 packages; CI runs the suite under
  the race detector plus golangci-lint with 12 linters.

**Do not quote** the old "166 samples/sec end-to-end" figure. It was measured on
a different machine, before group commit, single-threaded through HTTP, and it
describes one fsync plus a round trip per request rather than the engine's
capacity. Re-run the TSBS benchmark before putting an end-to-end number on a CV.

---

**Interview framing that holds up**

The strongest thing in this repo is not a feature, it is `CRITICAL_REVIEW.md`: a
severity-ranked teardown of the project's own v1, where each critical finding
maps to a fix in the code. Gorilla silently corrupting values when leading zeros
exceeded 31, an unbounded EWMA registry, a single NaN poisoning a detector
forever, a config package that could not be tested, and a missing label index
were all found, written down, and then fixed. "I reviewed my own design and
ranked what was wrong with it" is a better answer than any feature list.
