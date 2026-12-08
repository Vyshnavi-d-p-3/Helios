package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const testToken = "a-sufficiently-long-token"

func okHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
}

func doGet(t *testing.T, h http.Handler, path, authHeader string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestRequiresAuth_ScopeMatrix(t *testing.T) {
	cases := []struct {
		scope AuthScope
		path  string
		want  bool
	}{
		{AuthScopeNone, "/api/v1/write", false},
		{AuthScopeNone, "/api/v1/query", false},

		{AuthScopeWrite, "/api/v1/write", true},
		{AuthScopeWrite, "/api/v1/flush", true},
		{AuthScopeWrite, "/api/v1/compact", true},
		{AuthScopeWrite, "/api/v1/retention", true},
		{AuthScopeWrite, "/cluster/join", true},
		{AuthScopeWrite, "/api/v1/query", false},
		{AuthScopeWrite, "/metrics", false},

		{AuthScopeAll, "/api/v1/query", true},
		{AuthScopeAll, "/api/v1/query_range", true},
		{AuthScopeAll, "/metrics", true},
		{AuthScopeAll, "/api/v1/anomalies", true},
		{AuthScopeAll, "/api/v1/series", true},

		// Probes stay reachable under every scope so container health
		// checks work without a credential.
		{AuthScopeAll, "/livez", false},
		{AuthScopeAll, "/-/healthy", false},
		{AuthScopeAll, "/-/ready", false},
		{AuthScopeAll, "/healthz", false},
	}
	for _, c := range cases {
		if got := RequiresAuth(c.scope, c.path); got != c.want {
			t.Errorf("RequiresAuth(%q, %q) = %v, want %v", c.scope, c.path, got, c.want)
		}
	}
}

func TestWithAuth_RejectsMissingAndWrongCredentials(t *testing.T) {
	h := WithAuth(AuthScopeWrite, testToken, okHandler())

	for _, tc := range []struct {
		name   string
		header string
	}{
		{"no header", ""},
		{"empty bearer", "Bearer "},
		{"wrong token", "Bearer not-the-right-token-at-all"},
		{"wrong scheme", "Basic " + testToken},
		{"raw token, no scheme", testToken},
		// A prefix of the real token must not pass; constant-time compare
		// requires equal length, which is the point.
		{"token prefix", "Bearer " + testToken[:10]},
		{"token with suffix", "Bearer " + testToken + "x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := doGet(t, h, "/api/v1/write", tc.header)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
			if got := rec.Header().Get("WWW-Authenticate"); !strings.Contains(got, "Bearer") {
				t.Fatalf("WWW-Authenticate = %q, want a Bearer challenge", got)
			}
		})
	}
}

func TestWithAuth_AcceptsValidCredential(t *testing.T) {
	h := WithAuth(AuthScopeWrite, testToken, okHandler())
	for _, header := range []string{
		"Bearer " + testToken,
		"bearer " + testToken, // RFC 7235: the scheme is case-insensitive
		"BEARER " + testToken,
	} {
		rec := doGet(t, h, "/api/v1/write", header)
		if rec.Code != http.StatusOK {
			t.Fatalf("%q: status = %d, want 200", header, rec.Code)
		}
	}
}

func TestWithAuth_UnprotectedRoutesStayOpen(t *testing.T) {
	h := WithAuth(AuthScopeWrite, testToken, okHandler())
	for _, path := range []string{"/livez", "/-/healthy", "/api/v1/query", "/metrics"} {
		if rec := doGet(t, h, path, ""); rec.Code != http.StatusOK {
			t.Fatalf("%s: status = %d, want 200 without a credential", path, rec.Code)
		}
	}
}

func TestWithAuth_ScopeNoneIsPassThrough(t *testing.T) {
	h := WithAuth(AuthScopeNone, "", okHandler())
	if rec := doGet(t, h, "/api/v1/write", ""); rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 when auth is disabled", rec.Code)
	}
}

func TestWithMaxBody_RejectsOversizedBody(t *testing.T) {
	// The handler must attempt to read for MaxBytesReader to trip.
	readAll := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, 1024)
		for {
			_, err := r.Body.Read(buf)
			if err != nil {
				if strings.Contains(err.Error(), "too large") {
					w.WriteHeader(http.StatusRequestEntityTooLarge)
					return
				}
				break
			}
		}
		w.WriteHeader(http.StatusOK)
	})
	h := WithMaxBody(64, readAll)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/write", strings.NewReader(strings.Repeat("x", 4096)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/api/v1/write", strings.NewReader("small"))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 for a body under the cap", rec.Code)
	}
}

func TestWithSecurityHeaders(t *testing.T) {
	rec := doGet(t, WithSecurityHeaders(okHandler()), "/livez", "")
	for k, want := range map[string]string{
		"X-Content-Type-Options": "nosniff",
		"X-Frame-Options":        "DENY",
		"Referrer-Policy":        "no-referrer",
	} {
		if got := rec.Header().Get(k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
}
