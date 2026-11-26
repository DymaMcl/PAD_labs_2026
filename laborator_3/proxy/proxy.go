package proxy

import (
	"container/list"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"sync/atomic"
	"time"
)

var accountID = regexp.MustCompile("^ACC-[0-9]{1,9}$")

type backend struct {
	url     string
	healthy atomic.Bool
	breaker breaker
}

type Proxy struct {
	cfg                                                 Config
	backends                                            []*backend
	client                                              *http.Client
	cursor                                              atomic.Uint64
	slots                                               chan struct{}
	cache                                               cache
	hits, misses, stale, retries, rejected, unavailable atomic.Uint64
}

func New(cfg Config, urls []string) (*Proxy, error) {
	p := &Proxy{cfg: cfg, slots: make(chan struct{}, cfg.InFlight)}
	p.cache.items = make(map[string]*list.Element)
	transport := &http.Transport{MaxIdleConns: 128, MaxIdleConnsPerHost: 32, IdleConnTimeout: 30 * time.Second}
	if !cfg.BypassProtection {
		transport.DialContext = (&net.Dialer{Timeout: cfg.Connect}).DialContext
		transport.TLSHandshakeTimeout = cfg.Connect
		transport.ResponseHeaderTimeout = cfg.Read
	}
	p.client = &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	for _, raw := range urls {
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
			u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return nil, fmt.Errorf("invalid backend URL %q", raw)
		}
		b := &backend{url: u.Scheme + "://" + u.Host, breaker: breaker{state: "closed"}}
		b.healthy.Store(true)
		p.backends = append(p.backends, b)
	}
	if len(p.backends) == 0 {
		return nil, fmt.Errorf("at least one backend is required")
	}
	return p, nil
}

func (p *Proxy) StartHealthChecks(ctx context.Context) {
	if p.cfg.BypassProtection {
		return
	}
	for _, b := range p.backends {
		go p.checkHealth(ctx, b)
	}
}

func (p *Proxy) checkHealth(ctx context.Context, b *backend) {
	ticker := time.NewTicker(p.cfg.HealthInterval)
	defer ticker.Stop()
	for {
		probe, cancel := context.WithTimeout(ctx, p.cfg.HealthTimeout)
		req, _ := http.NewRequestWithContext(probe, "GET", b.url+"/health", nil)
		response, err := p.client.Do(req)
		healthy := err == nil && response.StatusCode == http.StatusNoContent
		if err == nil {
			response.Body.Close()
		}
		cancel()
		if b.healthy.Swap(healthy) != healthy {
			log.Printf("backend=%s healthy=%t", b.url, healthy)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *Proxy) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", serveDashboard)
	mux.HandleFunc("PUT /admin/backends/{index}/faults", p.setBackendFaults)
	mux.HandleFunc("GET /accounts/{id}", p.serveAccount)
	mux.HandleFunc("DELETE /admin/cache", func(w http.ResponseWriter, r *http.Request) {
		p.cache.clear()
		log.Print("cache invalidated")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		states := make(map[string]any, len(p.backends))
		for index, b := range p.backends {
			b.breaker.mu.Lock()
			states[b.url] = map[string]any{"index": index, "healthy": b.healthy.Load(), "breaker": b.breaker.state}
			b.breaker.mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"hit": p.hits.Load(), "miss": p.misses.Load(), "stale": p.stale.Load(),
			"retries": p.retries.Load(), "rejected": p.rejected.Load(), "unavailable": p.unavailable.Load(),
			"backends": states,
		})
	})
	return mux
}

func (p *Proxy) serveAccount(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !accountID.MatchString(id) || r.URL.RawQuery != "" {
		http.Error(w, "invalid account request", http.StatusBadRequest)
		return
	}

	now := time.Now()
	cached, epoch := p.cache.get(id, now, p.cfg)
	if cached.body != nil && now.Before(cached.stored.Add(p.cfg.TTL)) {
		p.hits.Add(1)
		writeAccount(w, id, "HIT", cached.body)
		return
	}
	p.misses.Add(1)
	log.Printf("account=%s cache=MISS", id)
	if !p.cfg.BypassProtection {
		select {
		case p.slots <- struct{}{}:
			defer func() { <-p.slots }()
		default:
			p.rejected.Add(1)
			log.Printf("account=%s rejected=bulkhead", id)
			p.fallback(w, id, cached, epoch, http.StatusTooManyRequests)
			return
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), p.cfg.Total)
	defer cancel()
	body, status := p.fetch(ctx, id)
	if status == http.StatusOK {
		p.cache.put(entry{key: id, body: body, stored: time.Now()}, epoch, p.cfg)
		writeAccount(w, id, "MISS", body)
		return
	}
	p.unavailable.Add(1)
	p.fallback(w, id, cached, epoch, status)
}

func (p *Proxy) fallback(w http.ResponseWriter, id string, cached entry, epoch uint64, status int) {
	if (status == http.StatusTooManyRequests || status >= 500) && p.cache.stale(cached, epoch, p.cfg) {
		p.stale.Add(1)
		w.Header().Set("Age", fmt.Sprint(int(time.Since(cached.stored).Seconds())))
		writeAccount(w, id, "STALE", cached.body)
		return
	}
	w.Header().Set("X-Cache", "MISS")
	http.Error(w, http.StatusText(status), status)
}

func writeAccount(w http.ResponseWriter, id, state string, body []byte) {
	if state != "MISS" {
		log.Printf("account=%s cache=%s", id, state)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Cache", state)
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(body)
}

func (p *Proxy) fetch(ctx context.Context, id string) ([]byte, int) {
	start := (p.cursor.Add(1) - 1) % uint64(len(p.backends))
	retries := p.cfg.Retries
	if p.cfg.BypassProtection {
		retries = 0
	}
	status := http.StatusServiceUnavailable
	delay := p.cfg.Backoff
	for attempt := 0; attempt <= retries; attempt++ {
		if ctx.Err() != nil {
			return nil, http.StatusGatewayTimeout
		}
		b, generation, next := p.selectBackend(start)
		if b == nil {
			log.Printf("account=%s rejected=no_available_backend", id)
			return nil, http.StatusServiceUnavailable
		}
		start = next
		if attempt > 0 {
			p.retries.Add(1)
			log.Printf("account=%s retry=%d backend=%s", id, attempt, b.url)
		}
		body, result := p.call(ctx, b, id)
		status = result
		if !p.cfg.BypassProtection {
			b.breaker.complete(b.url, generation, status >= 500, ctx.Err() == context.Canceled, p.cfg.BreakerFailures)
		}
		if status == http.StatusOK {
			return body, status
		}
		if status < 500 || attempt == retries {
			return nil, status
		}

		// Equal jitter. Backoff stays within the configured ceiling.
		timer := time.NewTimer(delay/2 + time.Duration(rand.Int63n(int64(delay/2)+1)))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, http.StatusGatewayTimeout
		}
		delay += min(delay, p.cfg.BackoffMax-delay)
	}
	return nil, status
}

func (p *Proxy) selectBackend(start uint64) (*backend, uint64, uint64) {
	for offset := range p.backends {
		index := (start + uint64(offset)) % uint64(len(p.backends))
		b := p.backends[index]
		if p.cfg.BypassProtection {
			return b, 0, index + 1
		}
		if b.healthy.Load() {
			if generation, ok := b.breaker.acquire(b.url, p.cfg.BreakerWait); ok {
				return b, generation, index + 1
			}
		}
	}
	return nil, 0, 0
}

func (p *Proxy) call(ctx context.Context, b *backend, id string) ([]byte, int) {
	if !p.cfg.BypassProtection {
		attempt, cancel := context.WithTimeout(ctx, p.cfg.Read)
		defer cancel()
		ctx = attempt
	}
	// HEAD uses GET upstream so it shares the same representation and cache key.
	req, _ := http.NewRequestWithContext(ctx, "GET", b.url+"/accounts/"+id, nil)
	response, err := p.client.Do(req)
	if err != nil {
		if timeout, ok := err.(net.Error); (ok && timeout.Timeout()) || ctx.Err() == context.DeadlineExceeded {
			return nil, http.StatusGatewayTimeout
		}
		return nil, http.StatusBadGateway
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
		if response.StatusCode >= 400 {
			return nil, response.StatusCode
		}
		return nil, http.StatusBadGateway
	}
	const maxBody = 16 * 1024
	body, err := io.ReadAll(io.LimitReader(response.Body, maxBody+1))
	if ctx.Err() == context.DeadlineExceeded {
		return nil, http.StatusGatewayTimeout
	}
	if err != nil || len(body) > maxBody || !json.Valid(body) {
		return nil, http.StatusBadGateway
	}
	return body, http.StatusOK
}
