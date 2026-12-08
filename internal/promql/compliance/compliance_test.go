package compliance

import (
	"testing"

	"github.com/vyshnavi-d-p-3/helios/internal/promql"
	"github.com/vyshnavi-d-p-3/helios/internal/storage"
)

type fixtureEngine struct {
	rows []promql.Series
}

// matches applies the label matchers the real storage layer would apply. The
// fixture used to ignore them, which quietly made every selector behave like a
// bare metric name and hid real differences between queries.
func matches(labels map[string]string, ms []promql.Matcher) (bool, error) {
	for _, m := range ms {
		v := labels[m.Name]
		switch m.Op {
		case promql.MatchEqual:
			if v != m.Value {
				return false, nil
			}
		case promql.MatchNotEqual:
			if v == m.Value {
				return false, nil
			}
		case promql.MatchRegex, promql.MatchNotRegex:
			re, err := promql.MatcherToRegex(m)
			if err != nil {
				return false, err
			}
			if re.MatchString(v) != (m.Op == promql.MatchRegex) {
				return false, nil
			}
		}
	}
	return true, nil
}

func (f *fixtureEngine) SelectSeries(metric string, ms []promql.Matcher, start, end int64) ([]promql.Series, error) {
	out := make([]promql.Series, 0, len(f.rows))
	for _, r := range f.rows {
		if r.Metric != metric {
			continue
		}
		ok, err := matches(r.Labels, ms)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		filtered := make([]storage.Sample, 0, len(r.Samples))
		for _, s := range r.Samples {
			if s.Timestamp >= start && s.Timestamp <= end {
				filtered = append(filtered, s)
			}
		}
		if len(filtered) == 0 {
			continue
		}
		out = append(out, promql.Series{
			Metric:  r.Metric,
			Labels:  r.Labels,
			Samples: filtered,
		})
	}
	return out, nil
}

func TestPromQLSubsetCompliance_Smoke(t *testing.T) {
	rows := []promql.Series{
		{
			Metric: "req_total",
			Labels: map[string]string{"job": "api", "status": "200"},
			Samples: []storage.Sample{
				{Timestamp: 0, Value: 0},
				{Timestamp: 60_000, Value: 60},
				{Timestamp: 120_000, Value: 120},
			},
		},
		{
			Metric: "req_total",
			Labels: map[string]string{"job": "api", "status": "500"},
			Samples: []storage.Sample{
				{Timestamp: 0, Value: 0},
				{Timestamp: 60_000, Value: 12},
				{Timestamp: 120_000, Value: 24},
			},
		},
		{
			Metric: "latency",
			Labels: map[string]string{"job": "api"},
			Samples: []storage.Sample{
				{Timestamp: 0, Value: 10},
				{Timestamp: 60_000, Value: 20},
				{Timestamp: 120_000, Value: 30},
			},
		},
	}
	eng := &fixtureEngine{rows: rows}

	tests := []struct {
		name       string
		query      string
		ts         int64
		wantVector int
		wantFirst  float64
	}{
		{name: "vector selector", query: `req_total{job="api"}`, ts: 120_000, wantVector: 2, wantFirst: 120},
		{name: "rate", query: `rate(req_total[1m])`, ts: 120_000, wantVector: 2, wantFirst: 1},
		{name: "irate", query: `irate(req_total[1m])`, ts: 120_000, wantVector: 2, wantFirst: 1},
		{name: "increase", query: `increase(req_total[1m])`, ts: 120_000, wantVector: 2, wantFirst: 60},
		{name: "avg over time", query: `avg_over_time(latency[2m])`, ts: 120_000, wantVector: 1, wantFirst: 20},
		{name: "sum by", query: `sum by (job) (req_total{job="api"})`, ts: 120_000, wantVector: 1, wantFirst: 144},
		{name: "count by", query: `count by (job) (req_total{job="api"})`, ts: 120_000, wantVector: 1, wantFirst: 2},
		// `without (status)` leaves {job="api"}, so both series collapse into
		// one group: the same shape `by (job)` produces above.
		{name: "sum without", query: `sum without (status) (req_total)`, ts: 120_000, wantVector: 1, wantFirst: 144},
		// `without (job, status)` drops every label, giving one global group.
		{name: "sum without all", query: `sum without (job, status) (req_total)`, ts: 120_000, wantVector: 1, wantFirst: 144},
		// `without ()` names nothing, so each series keeps its own identity.
		{name: "sum without empty", query: `sum without () (req_total)`, ts: 120_000, wantVector: 2, wantFirst: 120},
		{name: "vector plus scalar", query: `req_total{status="200"} + 10`, ts: 120_000, wantVector: 1, wantFirst: 130},
		{name: "scalar minus vector", query: `200 - req_total{status="200"}`, ts: 120_000, wantVector: 1, wantFirst: 80},
		{name: "vector divided by scalar", query: `req_total{status="200"} / 4`, ts: 120_000, wantVector: 1, wantFirst: 30},
		{name: "vector times vector", query: `req_total * req_total`, ts: 120_000, wantVector: 2, wantFirst: 14400},
		// Error ratio: 24/120 for status=500 has no 200-labelled counterpart,
		// so one-to-one matching drops both and an aggregate is needed.
		{name: "error ratio", query: `sum(req_total{status="500"}) / sum(req_total)`, ts: 120_000, wantVector: 1, wantFirst: 24.0 / 144.0},
		{name: "precedence", query: `1 + 2 * 3`, ts: 120_000, wantVector: 1, wantFirst: 7},
		{name: "parenthesised precedence", query: `(1 + 2) * 3`, ts: 120_000, wantVector: 1, wantFirst: 9},
		{name: "unary minus on vector", query: `-req_total{status="200"}`, ts: 120_000, wantVector: 1, wantFirst: -120},
		{name: "rate ratio", query: `rate(req_total{status="500"}[1m]) / 60`, ts: 120_000, wantVector: 1, wantFirst: 0.2 / 60},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := promql.Parse(tc.query)
			if err != nil {
				t.Fatalf("parse %q: %v", tc.query, err)
			}
			got, err := promql.EvalInstant(eng, expr, tc.ts)
			if err != nil {
				t.Fatalf("eval %q: %v", tc.query, err)
			}
			if len(got.Vector) != tc.wantVector {
				t.Fatalf("%q vector len=%d want=%d", tc.query, len(got.Vector), tc.wantVector)
			}
			if tc.wantVector > 0 {
				if diff(got.Vector[0].Value, tc.wantFirst) > 1e-9 {
					t.Fatalf("%q first value=%v want=%v", tc.query, got.Vector[0].Value, tc.wantFirst)
				}
			}
		})
	}
}

func TestPromQLSubsetCompliance_UnsupportedExamples(t *testing.T) {
	unsupported := []string{
		`req_total[5m:30s]`,
		`histogram_quantile(0.9, req_total[5m])`,
		`req_total == 1`,
		`req_total > 1`,
		`req_total and req_total`,
		`req_total or req_total`,
		`req_total % 2`,
		`req_total ^ 2`,
		`req_total + on(job) req_total`,
		`sum by (job) (req_total) without (status)`,
	}
	for _, q := range unsupported {
		t.Run(q, func(t *testing.T) {
			if _, err := promql.Parse(q); err == nil {
				t.Fatalf("expected unsupported query to fail parse: %q", q)
			}
		})
	}
}

func diff(a, b float64) float64 {
	if a > b {
		return a - b
	}
	return b - a
}
