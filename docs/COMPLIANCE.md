# PromQL Compliance (Helios Subset)

Helios intentionally supports a focused PromQL subset for v1. This document captures what is covered by smoke tests and what is explicitly out of scope.

## Supported

- Vector selectors with matchers:
  - `metric`
  - `metric{label="value"}`
  - operators: `=`, `!=`, `=~`, `!~`
- Range selectors:
  - `metric[5m]`, `metric[1h]`
- Range functions:
  - `rate()`, `irate()`, `increase()`
  - `avg_over_time()`, `sum_over_time()`, `count_over_time()`
  - `min_over_time()`, `max_over_time()`, `stddev_over_time()`
- Aggregations:
  - `sum`, `count`, `avg`, `min`, `max`
  - grouping forms: `sum by (job) (...)` and `sum without (instance) (...)`,
    on either side of the argument list but not both
- Binary arithmetic: `+`, `-`, `*`, `/`
  - scalar/scalar, scalar/vector (operand order preserved), vector/vector
  - vector/vector matches one-to-one on the full label set; unmatched series
    drop out and many-to-one raises rather than picking an arbitrary pair
  - a result drops its metric name
- Parenthesised grouping and unary minus

## Smoke-Tested Queries

The compliance smoke tests at `internal/promql/compliance/compliance_test.go` exercise representative supported queries:

- `req_total{job="api"}`
- `rate(req_total[1m])`
- `irate(req_total[1m])`
- `increase(req_total[1m])`
- `avg_over_time(latency[2m])`
- `sum by (job) (req_total{job="api"})`
- `count by (job) (req_total{job="api"})`
- `sum without (status) (req_total)`, `sum without () (req_total)`
- `req_total{status="200"} + 10`, `200 - req_total{status="200"}`
- `req_total * req_total`
- `sum(req_total{status="500"}) / sum(req_total)`
- `1 + 2 * 3`, `(1 + 2) * 3`, `-req_total{status="200"}`

## Unsupported (Current)

These are expected to fail parse/eval in current Helios:

- Comparison and set operators:
  - `req_total == 1`, `req_total > 1`
  - `req_total and req_total`, `req_total or req_total`
- Modulo and exponentiation:
  - `req_total % 2`, `req_total ^ 2`
- Vector matching modifiers:
  - `req_total + on(job) req_total`
- Two grouping clauses on one aggregation:
  - `sum by (job) (req_total) without (status)`
- Subqueries:
  - `req_total[5m:30s]`
- Histogram and advanced functions:
  - `histogram_quantile(...)`
- `offset`, `@` modifiers, and full Prometheus operator/function parity

## Notes

- This is a **smoke** compliance pass for the subset Helios claims, not full Prometheus compliance.
- The subset is intentionally small to keep parser/evaluator behavior predictable and testable while the storage engine matures.
