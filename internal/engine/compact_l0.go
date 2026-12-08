package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/vyshnavi-d-p-3/helios/internal/sstable"
)

// CompactL0 merges all on-disk sstables into a single v2 sstable, preserving the
// same (series, timestamp) tie-break as queries: files later in the sorted
// name list win on duplicates. A no-op if there is fewer than two tables.
// The memtable and WAL are unchanged.
func (e *Engine) CompactL0() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.sst) < 2 {
		return nil
	}
	if err := os.MkdirAll(filepath.Join(e.cfg.DataDir, "sst"), 0o750); err != nil {
		return err
	}
	outPath := filepath.Join(e.cfg.DataDir, "sst", fmt.Sprintf("%08d.sst", e.sstID))
	if err := sstable.CompactTo(outPath, e.sst); err != nil {
		return err
	}
	newT, err := sstable.OpenTable(outPath)
	if err != nil {
		_ = os.Remove(outPath)
		return err
	}
	newT.SetBlockCache(e.cache)
	for _, t := range e.sst {
		if t != nil {
			if e.cache != nil {
				e.cache.InvalidateSSTable(t.ID())
			}
			_ = t.Close()
			_ = os.Remove(t.Path())
		}
	}
	e.sst = []*sstable.Table{newT}
	e.sstID++
	return nil
}

// L0CompactionThreshold is the on-disk SSTable count that triggers an
// automatic compaction (0 = automatic compaction disabled).
func (e *Engine) L0CompactionThreshold() int {
	if e == nil {
		return 0
	}
	return e.cfg.L0CompactionThreshold
}

// CompactionCheckInterval is how often the background compactor checks the
// SSTable count (0 = disabled).
func (e *Engine) CompactionCheckInterval() time.Duration {
	if e == nil {
		return 0
	}
	return e.cfg.CompactionCheckInterval
}

// MaybeCompactL0 runs CompactL0 only when the on-disk SSTable count has
// reached L0CompactionThreshold, and reports whether it compacted. This is
// what the background compactor calls; POST /api/v1/compact still forces a
// compaction regardless of the threshold.
//
// The count is re-read under the lock inside CompactL0, so a racing flush
// between the check and the merge only means the next tick picks it up.
func (e *Engine) MaybeCompactL0() (bool, error) {
	if e == nil {
		return false, nil
	}
	threshold := e.cfg.L0CompactionThreshold
	if threshold <= 0 {
		return false, nil
	}
	e.mu.Lock()
	n := len(e.sst)
	e.mu.Unlock()
	if n < threshold || n < 2 {
		return false, nil
	}
	if err := e.CompactL0(); err != nil {
		return false, err
	}
	return true, nil
}
