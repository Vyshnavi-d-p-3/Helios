package config

import (
	"flag"
	"testing"
)

func TestParseArgs_freshFlagSet(t *testing.T) {
	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	cfg, err := ParseArgs(fs, []string{
		"-peers", "a,b,c",
		"-node-id", "n1",
		"-http-addr", ":18080",
		"-bootstrap=true",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v; peers=%#v bootstrap=%v", err, cfg.Peers, cfg.Bootstrap)
	}
	if cfg.NodeID != "n1" || cfg.HTTPAddr != ":18080" {
		t.Fatalf("unexpected cfg %+v", cfg)
	}
	if !cfg.Bootstrap || len(cfg.Peers) != 3 {
		t.Fatalf("bootstrap/peers: %+v", cfg)
	}
}

func TestValidate_anomalySettings(t *testing.T) {
	cfg := DefaultConfig()
	cfg.AnomalyEnabled = true
	cfg.AnomalyAlpha = 0
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected validation error for alpha")
	}
	cfg.AnomalyAlpha = 0.3
	cfg.AnomalyThreshold = 0
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected validation error for threshold")
	}
	cfg.AnomalyThreshold = 3.0
	if err := cfg.Validate(); err != nil {
		t.Fatalf("unexpected validation error: %v", err)
	}
}

func TestValidate_AuthAndTLS(t *testing.T) {
	base := func() Config {
		c := DefaultConfig()
		c.DataDir = "/tmp/helios-test"
		return c
	}

	t.Run("scope without token is rejected", func(t *testing.T) {
		c := base()
		c.AuthScope = "write"
		if err := c.Validate(); err == nil {
			t.Fatal("expected an error: a configured scope with a blank token fails open")
		}
	})

	t.Run("short token is rejected", func(t *testing.T) {
		c := base()
		c.AuthScope = "all"
		c.AuthToken = "short"
		if err := c.Validate(); err == nil {
			t.Fatal("expected an error for a token under 16 characters")
		}
	})

	t.Run("valid scope and token", func(t *testing.T) {
		c := base()
		c.AuthScope = "all"
		c.AuthToken = "a-sufficiently-long-token"
		if err := c.Validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("unknown scope is rejected", func(t *testing.T) {
		c := base()
		c.AuthScope = "sometimes"
		c.AuthToken = "a-sufficiently-long-token"
		if err := c.Validate(); err == nil {
			t.Fatal("expected an error for an unknown auth scope")
		}
	})

	t.Run("half-configured TLS is rejected", func(t *testing.T) {
		for _, c := range []Config{
			func() Config { x := base(); x.TLSCertFile = "/tmp/c.pem"; return x }(),
			func() Config { x := base(); x.TLSKeyFile = "/tmp/k.pem"; return x }(),
		} {
			if err := c.Validate(); err == nil {
				t.Fatal("expected an error when only one of cert/key is set")
			}
		}
	})

	t.Run("both TLS files set is accepted", func(t *testing.T) {
		c := base()
		c.TLSCertFile = "/tmp/c.pem"
		c.TLSKeyFile = "/tmp/k.pem"
		if err := c.Validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("default config needs no credential", func(t *testing.T) {
		if err := base().Validate(); err != nil {
			t.Fatalf("defaults should validate: %v", err)
		}
	})
}

func TestValidate_WALSyncMode(t *testing.T) {
	c := DefaultConfig()
	c.DataDir = "/tmp/helios-test"
	for _, mode := range []string{"immediate", "group", "batch"} {
		c.WALSyncMode = mode
		if err := c.Validate(); err != nil {
			t.Fatalf("mode %q should be valid: %v", mode, err)
		}
	}
	c.WALSyncMode = "eventually"
	if err := c.Validate(); err == nil {
		t.Fatal("expected an error for an unknown wal sync mode")
	}
}
