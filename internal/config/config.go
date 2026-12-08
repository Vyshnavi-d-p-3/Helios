// Package config provides typed configuration for Helios nodes.
//
// Configuration sources, in priority order:
//  1. Command-line flags
//  2. HELIOS_* environment variables
//  3. Defaults (DefaultConfig)
//
// v2 fix: configuration is now testable. v1 called flag.Parse() against the
// global flag.CommandLine, which has already been parsed by `go test` and
// can't be re-parsed. v2 takes an explicit FlagSet and []string args, with
// Parse() as a thin wrapper that uses os.Args[1:] for production.
package config

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all configuration for a Helios node.
type Config struct {
	NodeID string

	HTTPAddr string
	RaftAddr string

	Peers      []string
	ShardCount int
	Bootstrap  bool

	DataDir string
	// RaftDataDir is the directory for Raft log/snap stores. Empty means <data-dir>/raft.
	RaftDataDir     string
	MemtableMaxSize int64
	// WALSyncMode is "immediate" (one fsync per append) or "group" (group
	// commit: one fsync can cover every append buffered while the previous
	// one was in flight). Both return only once the record is durable.
	// "batch" is accepted as a historical alias for "group".
	WALSyncMode string

	// L0CompactionThreshold is the number of on-disk SSTables that triggers a
	// background compaction. 0 disables automatic compaction, leaving only
	// POST /api/v1/compact.
	L0CompactionThreshold int

	// CompactionCheckInterval is how often the SSTable count is checked
	// against L0CompactionThreshold. 0 disables automatic compaction.
	CompactionCheckInterval time.Duration

	// Retention: drop SSTables whose MaxTime is older than this.
	// 0 disables retention (all data kept indefinitely).
	RetentionPeriod time.Duration

	// RetentionGCTickInterval is how often EnforceRetention runs in the server
	// process. 0 disables background GC (use POST /api/v1/retention only).
	// Ignored when RetentionPeriod is 0.
	RetentionGCTickInterval time.Duration

	// Cardinality cap: per-metric series limit. Writes to a metric that
	// would exceed this are rejected with a clear error. 0 = unlimited
	// (NOT recommended in production — this is the single most common
	// cause of TSDB OOMs).
	MaxSeriesPerMetric int

	// AuthToken is the bearer token required on routes covered by AuthScope.
	// Empty disables authentication entirely.
	AuthToken string

	// AuthScope is "none", "write" (ingest and admin routes) or "all"
	// (everything except liveness and readiness probes).
	AuthScope string

	// TLSCertFile and TLSKeyFile enable HTTPS when both are set.
	TLSCertFile string
	TLSKeyFile  string

	// MaxRequestBytes caps any request body. 0 disables the cap.
	MaxRequestBytes int64

	// Pprof exposes /debug/pprof on the same HTTP port as the API. Default off;
	// enable only on trusted networks or via a local reverse proxy.
	Pprof bool

	// MaxQueryWindow caps end-start (and read queries) in wall-clock time. 0
	// disables the cap (not recommended for public endpoints).
	MaxQueryWindow time.Duration

	AnomalyEnabled       bool
	AnomalyAlpha         float64
	AnomalyThreshold     float64
	AnomalyWarmup        int
	AnomalyMaxSeries     int
	AnomalyStaleAfter    time.Duration
	BlockCacheMaxSamples int
	MaxFrozenMemtables   int

	LogLevel string
}

// DefaultConfig returns production-ready defaults.
func DefaultConfig() Config {
	return Config{
		NodeID:                  "helios-1",
		HTTPAddr:                ":8080",
		RaftAddr:                ":7000",
		ShardCount:              1, // single-shard by default; explicit opt-in to multi-shard
		Bootstrap:               false,
		DataDir:                 "./data",
		MemtableMaxSize:         64 * 1024 * 1024,
		WALSyncMode:             "group",
		L0CompactionThreshold:   4,
		CompactionCheckInterval: 30 * time.Second,
		RetentionPeriod:         30 * 24 * time.Hour, // 30 days
		RetentionGCTickInterval: 1 * time.Hour,
		MaxSeriesPerMetric:      100_000,
		AuthScope:               "none",
		MaxRequestBytes:         8 << 20,
		Pprof:                   false,
		MaxQueryWindow:          90 * 24 * time.Hour,
		AnomalyEnabled:          false,
		AnomalyAlpha:            0.3,
		AnomalyThreshold:        3.0,
		AnomalyWarmup:           10,
		AnomalyMaxSeries:        1_000_000,
		AnomalyStaleAfter:       6 * time.Hour,
		BlockCacheMaxSamples:    1_000_000,
		MaxFrozenMemtables:      4,
		LogLevel:                "info",
	}
}

// ParseArgs builds a Config from the given flag set and arguments.
// This is the testable seam — pass a fresh FlagSet to avoid global state.
//
// Resolution order: defaults → env → flags. Flags override env, env overrides
// defaults. List values (peers) accept comma-separated input.
//
// package flag stops at the first non-flag argument. For bool flags, prefer
// -bootstrap=true (or -bootstrap=false) when more flags follow; a bare
// -bootstrap makes the very next token the first "non-flag", so values like
// "true" or later "-peers" are not applied as flags.
func ParseArgs(fs *flag.FlagSet, args []string) (Config, error) {
	cfg := DefaultConfig()

	// Apply environment variables to the defaults BEFORE binding flags so
	// that flag defaults reflect the env-overridden values. This makes
	// `--help` show the values that would actually be used.
	cfg.applyEnv()

	var peersStr string
	fs.StringVar(&cfg.NodeID, "node-id", cfg.NodeID, "Unique node identifier")
	fs.StringVar(&cfg.HTTPAddr, "http-addr", cfg.HTTPAddr, "HTTP API listen address")
	fs.StringVar(&cfg.RaftAddr, "raft-addr", cfg.RaftAddr, "Raft transport listen address")
	fs.IntVar(&cfg.ShardCount, "shard-count", cfg.ShardCount, "Number of shards (1 = single-shard, replicated)")
	fs.BoolVar(&cfg.Bootstrap, "bootstrap", cfg.Bootstrap, "Bootstrap a new Raft cluster")
	fs.StringVar(&cfg.DataDir, "data-dir", cfg.DataDir, "Data directory")
	fs.StringVar(&cfg.RaftDataDir, "raft-data-dir", cfg.RaftDataDir, "Raft log/store directory; empty uses <data-dir>/raft")
	fs.Int64Var(&cfg.MemtableMaxSize, "memtable-max-size", cfg.MemtableMaxSize, "Max memtable size in bytes")
	fs.StringVar(&cfg.WALSyncMode, "wal-sync-mode", cfg.WALSyncMode, "WAL sync mode: immediate|group")
	fs.IntVar(&cfg.L0CompactionThreshold, "l0-compaction-threshold", cfg.L0CompactionThreshold, "Compact when the on-disk SSTable count reaches this; 0 = off")
	fs.DurationVar(&cfg.CompactionCheckInterval, "compaction-check-interval", cfg.CompactionCheckInterval, "How often to check the SSTable count against -l0-compaction-threshold; 0 = off")
	fs.DurationVar(&cfg.RetentionPeriod, "retention-period", cfg.RetentionPeriod, "Drop data older than this; 0 = unlimited")
	fs.DurationVar(&cfg.RetentionGCTickInterval, "retention-gc-interval", cfg.RetentionGCTickInterval, "Background SST retention GC period; 0 = off")
	fs.IntVar(&cfg.MaxSeriesPerMetric, "max-series-per-metric", cfg.MaxSeriesPerMetric, "Per-metric cardinality cap")
	fs.StringVar(&cfg.AuthToken, "auth-token", cfg.AuthToken, "Bearer token required on protected routes; empty disables auth")
	fs.StringVar(&cfg.AuthScope, "auth-scope", cfg.AuthScope, "Which routes require the token: none|write|all")
	fs.StringVar(&cfg.TLSCertFile, "tls-cert", cfg.TLSCertFile, "PEM certificate file; enables HTTPS with -tls-key")
	fs.StringVar(&cfg.TLSKeyFile, "tls-key", cfg.TLSKeyFile, "PEM private key file; enables HTTPS with -tls-cert")
	fs.Int64Var(&cfg.MaxRequestBytes, "max-request-bytes", cfg.MaxRequestBytes, "Cap on any request body in bytes; 0 = unlimited")
	fs.BoolVar(&cfg.Pprof, "pprof", cfg.Pprof, "Expose /debug/pprof (disable on untrusted networks)")
	fs.DurationVar(&cfg.MaxQueryWindow, "max-query-window", cfg.MaxQueryWindow, "Max time span for /query, /read; 0 = unlimited (risky for public services)")
	fs.BoolVar(&cfg.AnomalyEnabled, "anomaly-enabled", cfg.AnomalyEnabled, "Enable anomaly detection and SSE stream")
	fs.Float64Var(&cfg.AnomalyAlpha, "anomaly-alpha", cfg.AnomalyAlpha, "EWMA alpha in (0,1)")
	fs.Float64Var(&cfg.AnomalyThreshold, "anomaly-threshold", cfg.AnomalyThreshold, "Anomaly z-score threshold (>0)")
	fs.IntVar(&cfg.AnomalyWarmup, "anomaly-warmup", cfg.AnomalyWarmup, "Samples required before anomaly alerts")
	fs.IntVar(&cfg.AnomalyMaxSeries, "anomaly-max-series", cfg.AnomalyMaxSeries, "Max tracked series in anomaly registry")
	fs.DurationVar(&cfg.AnomalyStaleAfter, "anomaly-stale-after", cfg.AnomalyStaleAfter, "Evict anomaly detector state after inactivity")
	fs.IntVar(&cfg.BlockCacheMaxSamples, "block-cache-max-samples", cfg.BlockCacheMaxSamples, "Max decoded samples to keep in block cache")
	fs.IntVar(&cfg.MaxFrozenMemtables, "max-frozen-memtables", cfg.MaxFrozenMemtables, "Maximum queued frozen memtables before write backpressure")
	fs.StringVar(&cfg.LogLevel, "log-level", cfg.LogLevel, "Log level: debug|info|warn|error")
	fs.StringVar(&peersStr, "peers", strings.Join(cfg.Peers, ","), "Comma-separated Raft peers")

	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}

	if peersStr != "" {
		cfg.Peers = splitCSV(peersStr)
	}
	return cfg, nil
}

// Parse is the production entrypoint: a fresh FlagSet over os.Args[1:].
// Tests should call ParseArgs directly with their own FlagSet.
func Parse() (Config, error) {
	fs := flag.NewFlagSet("helios", flag.ContinueOnError)
	return ParseArgs(fs, os.Args[1:])
}

// applyEnv reads HELIOS_* environment variables and overrides matching fields.
// Unknown env vars are silently ignored (forwards-compatible).
func (c *Config) applyEnv() {
	getEnv := func(key string, set func(string)) {
		if v, ok := os.LookupEnv(key); ok && v != "" {
			set(v)
		}
	}

	getEnv("HELIOS_NODE_ID", func(v string) { c.NodeID = v })
	getEnv("HELIOS_HTTP_ADDR", func(v string) { c.HTTPAddr = v })
	getEnv("HELIOS_RAFT_ADDR", func(v string) { c.RaftAddr = v })
	getEnv("HELIOS_DATA_DIR", func(v string) { c.DataDir = v })
	getEnv("HELIOS_AUTH_TOKEN", func(v string) { c.AuthToken = v })
	getEnv("HELIOS_AUTH_SCOPE", func(v string) { c.AuthScope = v })
	getEnv("HELIOS_TLS_CERT", func(v string) { c.TLSCertFile = v })
	getEnv("HELIOS_TLS_KEY", func(v string) { c.TLSKeyFile = v })
	getEnv("HELIOS_RAFT_DIR", func(v string) { c.RaftDataDir = v })
	getEnv("HELIOS_LOG_LEVEL", func(v string) { c.LogLevel = v })
	getEnv("HELIOS_PEERS", func(v string) { c.Peers = splitCSV(v) })
	if v, ok := os.LookupEnv("HELIOS_PPROF"); ok {
		v = strings.ToLower(strings.TrimSpace(v))
		c.Pprof = v == "1" || v == "true" || v == "yes" || v == "on"
	}
	getEnv("HELIOS_MAX_QUERY_WINDOW", func(v string) {
		if d, err := time.ParseDuration(v); err == nil {
			c.MaxQueryWindow = d
		}
	})
	if v, ok := os.LookupEnv("HELIOS_ANOMALY_ENABLED"); ok {
		v = strings.ToLower(strings.TrimSpace(v))
		c.AnomalyEnabled = v == "1" || v == "true" || v == "yes" || v == "on"
	}
	getEnv("HELIOS_ANOMALY_ALPHA", func(v string) {
		if x, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
			c.AnomalyAlpha = x
		}
	})
	getEnv("HELIOS_ANOMALY_THRESHOLD", func(v string) {
		if x, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
			c.AnomalyThreshold = x
		}
	})
	getEnv("HELIOS_ANOMALY_WARMUP", func(v string) {
		if x, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			c.AnomalyWarmup = x
		}
	})
	getEnv("HELIOS_ANOMALY_MAX_SERIES", func(v string) {
		if x, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			c.AnomalyMaxSeries = x
		}
	})
	getEnv("HELIOS_ANOMALY_STALE_AFTER", func(v string) {
		if d, err := time.ParseDuration(v); err == nil {
			c.AnomalyStaleAfter = d
		}
	})
	getEnv("HELIOS_BLOCK_CACHE_MAX_SAMPLES", func(v string) {
		if x, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			c.BlockCacheMaxSamples = x
		}
	})
	getEnv("HELIOS_MAX_FROZEN_MEMTABLES", func(v string) {
		if x, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			c.MaxFrozenMemtables = x
		}
	})

	// Avoid pulling in strconv noise here — the flag pass will re-parse
	// these from string defaults if they're flag-overridable. For env-only
	// numeric values, add explicit parsers as the need arises.
	if v, ok := os.LookupEnv("HELIOS_BOOTSTRAP"); ok {
		c.Bootstrap = v == "true" || v == "1"
	}
	getEnv("HELIOS_RETENTION_GC_INTERVAL", func(v string) {
		if d, err := time.ParseDuration(v); err == nil {
			c.RetentionGCTickInterval = d
		}
	})
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := parts[:0]
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Validate returns the first internal-consistency error, or nil.
func (c Config) Validate() error {
	if c.NodeID == "" {
		return fmt.Errorf("node-id is required")
	}
	if c.DataDir == "" {
		return fmt.Errorf("data-dir is required")
	}
	if c.ShardCount < 1 {
		return fmt.Errorf("shard-count must be >= 1, got %d", c.ShardCount)
	}
	if c.MemtableMaxSize < 1<<20 {
		return fmt.Errorf("memtable-max-size must be >= 1MiB, got %d", c.MemtableMaxSize)
	}
	if c.WALSyncMode != "immediate" && c.WALSyncMode != "group" && c.WALSyncMode != "batch" {
		return fmt.Errorf("wal-sync-mode must be 'immediate' or 'group', got %q", c.WALSyncMode)
	}
	switch c.AuthScope {
	case "none", "write", "all":
	default:
		return fmt.Errorf("auth-scope must be 'none', 'write' or 'all', got %q", c.AuthScope)
	}
	// Failing open on a blank token is the mistake this check exists to stop:
	// a scope was configured, so the operator meant the routes to be closed.
	if c.AuthScope != "none" && c.AuthToken == "" {
		return fmt.Errorf("auth-scope %q requires -auth-token (or HELIOS_AUTH_TOKEN)", c.AuthScope)
	}
	if c.AuthToken != "" && len(c.AuthToken) < 16 {
		return fmt.Errorf("auth-token must be at least 16 characters, got %d", len(c.AuthToken))
	}
	if (c.TLSCertFile == "") != (c.TLSKeyFile == "") {
		return fmt.Errorf("-tls-cert and -tls-key must be set together")
	}
	if c.MaxRequestBytes < 0 {
		return fmt.Errorf("max-request-bytes must be >= 0, got %d", c.MaxRequestBytes)
	}
	if c.L0CompactionThreshold < 0 {
		return fmt.Errorf("l0-compaction-threshold must be >= 0, got %d", c.L0CompactionThreshold)
	}
	if c.CompactionCheckInterval < 0 {
		return fmt.Errorf("compaction-check-interval must be >= 0, got %v", c.CompactionCheckInterval)
	}
	if c.MaxQueryWindow < 0 {
		return fmt.Errorf("max-query-window must be >= 0, got %v", c.MaxQueryWindow)
	}
	if c.AnomalyEnabled {
		if c.AnomalyAlpha <= 0 || c.AnomalyAlpha >= 1 {
			return fmt.Errorf("anomaly-alpha must be in (0,1), got %v", c.AnomalyAlpha)
		}
		if c.AnomalyThreshold <= 0 {
			return fmt.Errorf("anomaly-threshold must be > 0, got %v", c.AnomalyThreshold)
		}
	}
	if c.BlockCacheMaxSamples <= 0 {
		return fmt.Errorf("block-cache-max-samples must be > 0, got %d", c.BlockCacheMaxSamples)
	}
	if c.MaxFrozenMemtables <= 0 {
		return fmt.Errorf("max-frozen-memtables must be > 0, got %d", c.MaxFrozenMemtables)
	}
	return nil
}
