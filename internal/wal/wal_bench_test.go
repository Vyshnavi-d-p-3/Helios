package wal

import (
	"path/filepath"
	"testing"

	"github.com/vyshnavi-d-p-3/helios/internal/storage"
)

func BenchmarkAppend_Binary(b *testing.B) {
	p := filepath.Join(b.TempDir(), "bench.wal")
	w, err := Open(p)
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()

	samples := make([]storage.Sample, 100)
	for i := range samples {
		samples[i] = storage.Sample{
			Metric:    "req_total",
			Labels:    map[string]string{"job": "api", "env": "dev"},
			Timestamp: int64(i * 1000),
			Value:     float64(i),
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := w.Append(samples); err != nil {
			b.Fatal(err)
		}
	}
}

// benchmarkConcurrentAppend measures the throughput difference the sync mode
// actually makes. Under one writer the two modes are equivalent: there is
// never a second append to coalesce with. The gap opens up with concurrency,
// where SyncImmediate serialises one fsync per append and SyncGroup lets one
// fsync cover the whole set that queued behind it.
func benchmarkConcurrentAppend(b *testing.B, mode string, writers int) {
	p := filepath.Join(b.TempDir(), "bench.wal")
	w, err := OpenWithOptions(p, Options{SyncMode: mode})
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()

	samples := make([]storage.Sample, 100)
	for i := range samples {
		samples[i] = storage.Sample{
			Metric:    "req_total",
			Labels:    map[string]string{"job": "api", "env": "dev"},
			Timestamp: int64(i * 1000),
			Value:     float64(i),
		}
	}

	b.SetParallelism(writers)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := w.Append(samples); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.ReportMetric(float64(b.N)*100/b.Elapsed().Seconds(), "samples/sec")
}

func BenchmarkAppend_Immediate_1(b *testing.B)  { benchmarkConcurrentAppend(b, SyncImmediate, 1) }
func BenchmarkAppend_Group_1(b *testing.B)      { benchmarkConcurrentAppend(b, SyncGroup, 1) }
func BenchmarkAppend_Immediate_16(b *testing.B) { benchmarkConcurrentAppend(b, SyncImmediate, 16) }
func BenchmarkAppend_Group_16(b *testing.B)     { benchmarkConcurrentAppend(b, SyncGroup, 16) }
func BenchmarkAppend_Immediate_64(b *testing.B) { benchmarkConcurrentAppend(b, SyncImmediate, 64) }
func BenchmarkAppend_Group_64(b *testing.B)     { benchmarkConcurrentAppend(b, SyncGroup, 64) }
