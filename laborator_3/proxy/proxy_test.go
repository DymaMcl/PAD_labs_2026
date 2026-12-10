package proxy

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestCacheStaleAndInvalidation(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusOK)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(int(status.Load()))
		_, _ = w.Write([]byte(`{"balance_minor":1000}`))
	}))
	defer backend.Close()
	cfg, err := FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	cfg.TTL, cfg.Stale = time.Minute, time.Minute
	cfg.BypassProtection, cfg.BreakerWait = false, time.Minute
	cfg.Retries, cfg.BreakerFailures = 0, 1
	p, err := New(cfg, []string{backend.URL})
	if err != nil {
		t.Fatal(err)
	}
	request := func(method, path string, wantStatus int, wantCache string) {
		t.Helper()
		w := httptest.NewRecorder()
		p.Handler().ServeHTTP(w, httptest.NewRequest(method, path, nil))
		if w.Code != wantStatus || w.Header().Get("X-Cache") != wantCache {
			t.Fatalf("%s %s: status=%d cache=%q", method, path, w.Code, w.Header().Get("X-Cache"))
		}
	}

	const key = "ACC-1"
	const path = "/accounts/" + key
	request("GET", path, 200, "MISS")
	request("GET", path, 200, "HIT")
	cached, epoch := p.cache.get(key, time.Now(), cfg)
	cached.stored = time.Now().Add(-cfg.TTL)
	p.cache.put(cached, epoch, cfg)
	status.Store(http.StatusServiceUnavailable)
	request("GET", path, 200, "STALE")
	// The backend has now opened its circuit, so subsequent requests use the fallback.
	request("GET", path, 200, "STALE")
	request("DELETE", "/admin/cache", 204, "")
	p.cache.put(cached, epoch, cfg) // A fetch begun before invalidation cannot restore the entry.
	request("GET", path, 503, "MISS")
}

func TestBreakerHalfOpenAdmitsOneProbe(t *testing.T) {
	b := breaker{state: "closed"}
	generation, ok := b.acquire("replica", time.Second)
	if !ok {
		t.Fatal("closed breaker rejected traffic")
	}
	b.complete("replica", generation, true, false, 1)
	if _, ok := b.acquire("replica", time.Second); ok {
		t.Fatal("open breaker admitted traffic")
	}

	b.opened = time.Now().Add(-time.Second)
	probe, ok := b.acquire("replica", time.Second)
	if !ok {
		t.Fatal("half-open breaker rejected its probe")
	}
	if _, ok := b.acquire("replica", time.Second); ok {
		t.Fatal("half-open breaker admitted a second probe")
	}
	b.complete("replica", generation, false, false, 1)
	if b.state != "half-open" {
		t.Fatal("old completion changed the breaker state")
	}
	b.complete("replica", probe, false, false, 1)
	if b.state != "closed" {
		t.Fatalf("state = %s", b.state)
	}
}
