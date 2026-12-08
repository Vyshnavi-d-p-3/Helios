// Command helios is the Helios TSDB process entry point.
//
// This file imports net/http/pprof for its side effect, which gosec flags
// (G108) because the import registers pprof handlers on
// http.DefaultServeMux. Helios never serves DefaultServeMux: the server runs
// on its own mux, and the only route to those handlers is withPprof, which is
// wrapped around that mux solely when -pprof is set (default false). The
// import is inert unless an operator opts in.
package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof" //nolint:gosec // G108: gated behind -pprof; see withPprof
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/vyshnavi-d-p-3/helios/internal/anomaly"
	"github.com/vyshnavi-d-p-3/helios/internal/api"
	"github.com/vyshnavi-d-p-3/helios/internal/cluster"
	"github.com/vyshnavi-d-p-3/helios/internal/config"
	"github.com/vyshnavi-d-p-3/helios/internal/engine"
	"github.com/vyshnavi-d-p-3/helios/internal/storage"
)

// withPprof serves net/http/pprof (heap, profile, etc.) and delegates other paths
// to next. pprof is registered on http.DefaultServeMux by the import side effect.
// Do not expose this service untrusted; restrict the listen address or a reverse proxy in production.
func withPprof(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/debug/pprof") {
			http.DefaultServeMux.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// runRetentionInitialDelay runs one EnforceRetention after a short delay (cancel on shutdown).
func runRetentionInitialDelay(ctx context.Context, eng *engine.Engine) {
	t := time.NewTimer(10 * time.Second)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return
	case <-t.C:
		n, err := eng.EnforceRetention()
		if err != nil {
			log.Printf("retention (initial): %v", err)
			return
		}
		if n > 0 {
			log.Printf("retention (initial): removed %d sstable file(s)", n)
		}
	}
}

// runRetentionBackground calls EnforceRetention on a timer until ctx is done.
func runRetentionBackground(ctx context.Context, eng *engine.Engine, cfg config.Config) {
	t := time.NewTicker(cfg.RetentionGCTickInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			n, err := eng.EnforceRetention()
			if err != nil {
				log.Printf("retention gc: %v", err)
				continue
			}
			if n > 0 {
				log.Printf("retention gc: removed %d sstable file(s)", n)
			}
		}
	}
}

// runCompactionBackground merges L0 SSTables once their count reaches
// -l0-compaction-threshold. Without this, SSTable count grows with every
// memtable flush and every query fans out across all of them; compaction only
// ever happened if an operator called POST /api/v1/compact by hand.
func runCompactionBackground(ctx context.Context, eng *engine.Engine, cfg config.Config) {
	t := time.NewTicker(cfg.CompactionCheckInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			before := eng.SSTCount()
			did, err := eng.MaybeCompactL0()
			if err != nil {
				log.Printf("compaction: %v", err)
				continue
			}
			if did {
				log.Printf("compaction: merged %d sstable file(s) into 1", before)
			}
		}
	}
}

// isLoopback reports whether a listen address binds only to the local host.
// Used to decide whether running without auth or TLS deserves a warning.
func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	switch host {
	case "localhost":
		return true
	case "", "0.0.0.0", "[::]", "::":
		return false
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

// Version is set at build time (e.g. -ldflags "-X main.Version=0.1.0").
var Version = "dev"

func main() {
	log.SetFlags(0)
	log.SetPrefix("helios: ")

	cfg, err := config.Parse()
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		log.Fatalf("config: %v", err)
	}

	if err := os.MkdirAll(cfg.DataDir, 0o750); err != nil {
		log.Fatalf("data dir: %v", err)
	}

	eng, err := engine.Open(cfg)
	if err != nil {
		log.Fatalf("engine: %v", err)
	}
	defer eng.Close()

	var cnode *cluster.Node
	if cfg.Bootstrap || len(cfg.Peers) > 0 {
		raftBind, raftAdvertise, err := cluster.RaftBindAdvertise(cfg.RaftAddr)
		if err != nil {
			log.Fatalf("raft addr: %v", err)
		}
		httpAdv, err := cluster.HTTPAdvertise(cfg.HTTPAddr, raftAdvertise)
		if err != nil {
			log.Fatalf("cluster http advertise: %v", err)
		}
		cn, err := cluster.NewNode(cluster.Config{
			NodeID:           cfg.NodeID,
			DataDir:          cfg.DataDir,
			RaftDir:          cfg.RaftDataDir,
			BindAddr:         raftBind,
			Advertise:        raftAdvertise,
			HTTPAdvertise:    httpAdv,
			Bootstrap:        cfg.Bootstrap,
			Peers:            cfg.Peers,
			SnapshotInterval: 2 * time.Minute,
		}, eng)
		if err != nil {
			log.Fatalf("cluster: %v", err)
		}
		cnode = cn
		eng.SetClusterApply(func(samples []storage.Sample) error {
			return cnode.Replicate(samples)
		})
		log.Printf("cluster: raft advertise=%s http advertise=%s bootstrap=%v peers=%d",
			raftAdvertise, httpAdv, cfg.Bootstrap, len(cfg.Peers))
	}
	defer func() {
		if cnode != nil {
			if err := cnode.Shutdown(); err != nil {
				log.Printf("cluster shutdown: %v", err)
			}
		}
	}()

	runCtx, stopBackground := context.WithCancel(context.Background())
	defer stopBackground()
	if cfg.RetentionPeriod > 0 && cfg.RetentionGCTickInterval > 0 {
		go runRetentionBackground(runCtx, eng, cfg)
	}
	// One shot shortly after start so we do not wait a full tick before the first GC.
	if cfg.RetentionPeriod > 0 {
		go runRetentionInitialDelay(runCtx, eng)
	}
	if cfg.L0CompactionThreshold > 0 && cfg.CompactionCheckInterval > 0 {
		go runCompactionBackground(runCtx, eng, cfg)
	}

	h := &api.Handler{Eng: eng, Version: Version, Cluster: cnode}
	if cfg.AnomalyEnabled {
		reg := anomaly.NewRegistry(anomaly.RegistryConfig{
			Alpha:      cfg.AnomalyAlpha,
			Threshold:  cfg.AnomalyThreshold,
			Warmup:     cfg.AnomalyWarmup,
			MaxSeries:  cfg.AnomalyMaxSeries,
			StaleAfter: cfg.AnomalyStaleAfter,
		})
		eng.AttachAnomalyRegistry(reg)
		h.Anomaly = &api.AnomalyHandler{Reg: reg}
		go func() {
			t := time.NewTicker(10 * time.Minute)
			defer t.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case <-t.C:
					reg.PruneStale(time.Now())
				}
			}
		}()
	}
	mux := api.NewServeMux(h)
	var handler http.Handler = mux
	if cfg.Pprof {
		handler = withPprof(mux)
	}
	// Order matters: cap the body before anything reads it, authenticate
	// before a handler acts, and set headers on every response including the
	// 401s produced above.
	handler = api.WithAuth(api.AuthScope(cfg.AuthScope), cfg.AuthToken, handler)
	handler = api.WithMaxBody(cfg.MaxRequestBytes, handler)
	handler = api.WithSecurityHeaders(handler)

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       2 * time.Minute,
		WriteTimeout:      2 * time.Minute,
		IdleTimeout:       120 * time.Second,
	}
	tlsEnabled := cfg.TLSCertFile != "" && cfg.TLSKeyFile != ""
	if tlsEnabled {
		srv.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	go func() {
		scheme := "http"
		if tlsEnabled {
			scheme = "https"
		}
		log.Printf("%s listening on %s", scheme, cfg.HTTPAddr)
		var err error
		if tlsEnabled {
			err = srv.ListenAndServeTLS(cfg.TLSCertFile, cfg.TLSKeyFile)
		} else {
			err = srv.ListenAndServe()
		}
		if err != nil && err != http.ErrServerClosed {
			log.Fatalf("http: %v", err)
		}
	}()

	if cfg.AuthScope == "none" && !isLoopback(cfg.HTTPAddr) {
		log.Printf("WARNING: -auth-scope=none on a non-loopback address (%s): every endpoint, including ingest and admin, is open to anyone who can reach this port", cfg.HTTPAddr)
	}
	if !tlsEnabled && cfg.AuthToken != "" && !isLoopback(cfg.HTTPAddr) {
		log.Printf("WARNING: bearer token sent over plaintext HTTP on %s; set -tls-cert and -tls-key, or terminate TLS in front of this process", cfg.HTTPAddr)
	}

	log.Printf("helios %s node=%s mem_points=%d next_wal_seq=%d",
		Version, cfg.NodeID, eng.MemLen(), eng.NextWALSeq())
	if cfg.RetentionPeriod > 0 && cfg.RetentionGCTickInterval > 0 {
		log.Printf("retention: background GC every %s (max SST age %s)", cfg.RetentionGCTickInterval, cfg.RetentionPeriod)
	}
	if cfg.L0CompactionThreshold > 0 && cfg.CompactionCheckInterval > 0 {
		log.Printf("compaction: background check every %s (threshold %d sstables)", cfg.CompactionCheckInterval, cfg.L0CompactionThreshold)
	}
	if cfg.MaxQueryWindow > 0 {
		log.Printf("max query window: %s", cfg.MaxQueryWindow)
	}
	pprofLine := "pprof: disabled"
	if cfg.Pprof {
		pprofLine = "pprof: GET /debug/pprof/ (local/trusted use)"
	}
	clusterLine := ""
	if cnode != nil {
		clusterLine = "  cluster: GET /cluster/leader POST /cluster/join"
	}
	log.Printf("probes: GET /-/healthy /-/ready GET /livez  %s  read: GET /api/v1/query /api/v1/query_range  write: POST /api/v1/write (leader-forwarded when clustered)%s  flush: POST /api/v1/flush  compact: POST /api/v1/compact  retention: POST /api/v1/retention  GET /metrics  data_dir=%s", pprofLine, clusterLine, cfg.DataDir)
	fmt.Fprintln(os.Stdout, "Helios: Ctrl+C to stop.")

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	stopBackground()
	log.Print("shutting down http")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("http shutdown: %v", err)
	}
}
