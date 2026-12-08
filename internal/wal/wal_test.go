package wal

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/vyshnavi-d-p-3/helios/internal/storage"
)

func TestWAL_append_scan_roundTrip(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "test.wal")
	w, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	samples := []storage.Sample{
		{Metric: "m", Timestamp: 1, Value: 1.0},
	}
	seq, err := w.Append(samples)
	if err != nil {
		t.Fatal(err)
	}
	if seq != 1 {
		t.Fatalf("seq=%d", seq)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	var count int
	err = Scan(p, func(e Entry) error {
		count++
		if e.Seq != 1 || len(e.Samples) != 1 {
			t.Fatalf("entry %+v", e)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("count=%d", count)
	}

	// Reopen: next seq should continue
	w2, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	if w2.NextSeq() != 2 {
		t.Fatalf("next=%d", w2.NextSeq())
	}
	s2, err := w2.Append(samples)
	if err != nil {
		t.Fatal(err)
	}
	if s2 != 2 {
		t.Fatalf("seq2=%d", s2)
	}
	_ = w2.Close()
}

func TestWAL_rejectsEmptyBatch(t *testing.T) {
	w, err := Open(filepath.Join(t.TempDir(), "x.wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.Append(nil); err == nil {
		t.Fatal("expected error")
	}
	if _, err := w.Append([]storage.Sample{}); err == nil {
		t.Fatal("expected error")
	}
}

func TestWAL_rejectsCorruptCrc(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "bad.wal")
	w, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w.Append([]storage.Sample{{Metric: "x", Timestamp: 1, Value: 1}})
	_ = w.Close()
	b, _ := os.ReadFile(p)
	// flip one byte in the middle of the payload (after magic+len+some payload)
	if len(b) < 20 {
		t.Fatalf("file short: %d", len(b))
	}
	b[12] ^= 0x40
	_ = os.WriteFile(p, b, 0o644)
	if _, err := Open(p); err == nil {
		t.Fatal("expected replay error on corrupt wal")
	}
}

func TestWAL_openAndScan_HLW1Compatibility(t *testing.T) {
	p := filepath.Join(t.TempDir(), "v1.wal")
	entry := Entry{
		Seq: 1,
		Samples: []storage.Sample{{
			Metric:    "m",
			Labels:    map[string]string{"job": "api"},
			Timestamp: 10,
			Value:     2.5,
		}},
	}
	payload, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 0, 4+4+len(payload)+4)
	b = append(b, magicV1...)
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(payload)))
	b = append(b, hdr[:]...)
	b = append(b, payload...)
	binary.LittleEndian.PutUint32(hdr[:], crc32.Checksum(payload, castagnoli))
	b = append(b, hdr[:]...)
	if err := os.WriteFile(p, b, 0o640); err != nil {
		t.Fatal(err)
	}

	w, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	if w.NextSeq() != 2 {
		t.Fatalf("next seq=%d", w.NextSeq())
	}
	if _, err := w.Append([]storage.Sample{{Metric: "m", Timestamp: 20, Value: 3.0}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	var got int
	if err := Scan(p, func(e Entry) error {
		got++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got != 2 {
		t.Fatalf("entries=%d", got)
	}
}

// TestGroupCommit_DurableAfterAppend is the guarantee that matters: when a
// concurrent Append returns, its record must already be readable from disk by
// a fresh reader. Group commit changes how many fsyncs happen, never whether
// a returned record is durable.
func TestGroupCommit_DurableAfterAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "group.wal")
	w, err := OpenWithOptions(path, Options{SyncMode: SyncGroup})
	if err != nil {
		t.Fatal(err)
	}
	if w.SyncMode() != SyncGroup {
		t.Fatalf("sync mode = %q, want %q", w.SyncMode(), SyncGroup)
	}

	const writers = 16
	const perWriter = 8

	var wg sync.WaitGroup
	errs := make(chan error, writers*perWriter)
	seqs := make(chan uint64, writers*perWriter)

	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				seq, err := w.Append([]storage.Sample{{
					Metric:    "m",
					Labels:    map[string]string{"writer": strconv.Itoa(id)},
					Timestamp: int64(j),
					Value:     float64(id),
				}})
				if err != nil {
					errs <- err
					return
				}
				seqs <- seq
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	close(seqs)

	for err := range errs {
		t.Fatalf("append: %v", err)
	}

	// Sequence numbers must be unique and dense: no gaps, no reuse.
	seen := make(map[uint64]bool)
	var maxSeq uint64
	for s := range seqs {
		if seen[s] {
			t.Fatalf("duplicate sequence %d", s)
		}
		seen[s] = true
		if s > maxSeq {
			maxSeq = s
		}
	}
	if len(seen) != writers*perWriter {
		t.Fatalf("got %d sequences, want %d", len(seen), writers*perWriter)
	}
	if maxSeq != uint64(writers*perWriter) {
		t.Fatalf("max sequence %d, want %d (gap in numbering)", maxSeq, writers*perWriter)
	}

	// Read the file back without closing the WAL. Everything acknowledged
	// above must already be there.
	count := 0
	if err := Scan(path, func(e Entry) error {
		count++
		if !seen[e.Seq] {
			return fmt.Errorf("scanned unknown sequence %d", e.Seq)
		}
		return nil
	}); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if count != writers*perWriter {
		t.Fatalf("scanned %d records, want %d acknowledged", count, writers*perWriter)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestGroupCommit_TruncateDuringConcurrentAppends exercises the handle swap
// against in-flight syncs; without drainSyncLocked this races on the file.
func TestGroupCommit_TruncateDuringConcurrentAppends(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trunc.wal")
	w, err := OpenWithOptions(path, Options{SyncMode: SyncGroup})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// A truncate racing an append may legitimately fail; the
				// point is that it must not corrupt state or panic.
				_, _ = w.Append([]storage.Sample{{Metric: "m", Timestamp: 1, Value: 1}})
			}
		}()
	}
	for i := 0; i < 5; i++ {
		if err := w.Truncate(); err != nil {
			t.Fatalf("truncate: %v", err)
		}
	}
	close(stop)
	wg.Wait()
}

func TestGroupCommit_ModeAliases(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"", SyncImmediate},
		{"immediate", SyncImmediate},
		{"group", SyncGroup},
		{"batch", SyncGroup},
		{"nonsense", SyncImmediate},
	} {
		if got := (Options{SyncMode: tc.in}).normalized(); got != tc.want {
			t.Fatalf("mode %q normalized to %q, want %q", tc.in, got, tc.want)
		}
	}
}
