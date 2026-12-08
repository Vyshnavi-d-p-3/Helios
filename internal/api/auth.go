package api

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

// AuthScope selects which routes a bearer token is required on.
type AuthScope string

const (
	// AuthScopeNone disables authentication entirely.
	AuthScopeNone AuthScope = "none"

	// AuthScopeWrite protects the routes that change state or act on the
	// cluster: ingestion, flush, compact, retention and cluster join. Reads,
	// metrics and probes stay open, which suits a Prometheus-style setup
	// where scrapers are on a trusted network.
	AuthScopeWrite AuthScope = "write"

	// AuthScopeAll additionally protects reads, metadata, metrics and the
	// anomaly stream. Liveness and readiness probes stay open under every
	// scope so container health checks keep working without a credential.
	AuthScopeAll AuthScope = "all"
)

// alwaysPublic are the probe endpoints. A container runtime or load balancer
// has to reach these before it can be given a credential, and they disclose
// nothing beyond whether the process is up.
var alwaysPublic = map[string]bool{
	"/livez":     true,
	"/-/healthy": true,
	"/-/ready":   true,
	"/healthz":   true,
}

// writeScoped are the state-changing and cluster-control routes.
var writeScoped = map[string]bool{
	"/api/v1/write":     true,
	"/api/v1/flush":     true,
	"/api/v1/compact":   true,
	"/api/v1/retention": true,
	"/cluster/join":     true,
}

// RequiresAuth reports whether a path needs a credential under a given scope.
func RequiresAuth(scope AuthScope, path string) bool {
	if scope == AuthScopeNone {
		return false
	}
	if alwaysPublic[path] {
		return false
	}
	if scope == AuthScopeAll {
		return true
	}
	return writeScoped[path]
}

// bearerToken extracts the credential from an Authorization header. The scheme
// is matched case-insensitively because RFC 7235 says it is case-insensitive
// and clients vary.
func bearerToken(r *http.Request) (string, bool) {
	h := r.Header.Get("Authorization")
	if h == "" {
		return "", false
	}
	const prefix = "bearer "
	if len(h) < len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return "", false
	}
	return strings.TrimSpace(h[len(prefix):]), true
}

// WithAuth wraps next so that routes in scope require `Authorization: Bearer
// <token>`.
//
// The comparison is constant time. An empty token with a scope other than
// "none" is a configuration error and is rejected at startup rather than here,
// because failing open on a blank token is exactly the mistake this is meant
// to prevent.
func WithAuth(scope AuthScope, token string, next http.Handler) http.Handler {
	if scope == AuthScopeNone {
		return next
	}
	want := []byte(token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !RequiresAuth(scope, r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		got, ok := bearerToken(r)
		// Compare even when the header is missing or malformed, so the
		// response time does not reveal which of the two it was.
		valid := subtle.ConstantTimeCompare([]byte(got), want) == 1
		if !ok || !valid {
			w.Header().Set("WWW-Authenticate", `Bearer realm="helios"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// WithMaxBody caps the request body on every route. Handlers that parse a body
// already apply their own tighter limits; this is the backstop that keeps an
// unbounded upload from being buffered by a route that forgot one.
func WithMaxBody(maxBytes int64, next http.Handler) http.Handler {
	if maxBytes <= 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
		}
		next.ServeHTTP(w, r)
	})
}

// WithSecurityHeaders sets conservative response headers. The API serves JSON
// and protobuf to programs, never markup to a browser, so denying framing and
// content-type sniffing costs nothing.
func WithSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}
