package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"time"
)

type scenario struct {
	Name       string `json:"name"`
	Cache      bool   `json:"cache"`
	Protection bool   `json:"protection"`
	Fault      string `json:"fault"`
}

type sample struct {
	ScheduledMS     float64 `json:"scheduled_ms"`
	DispatchDelayMS float64 `json:"dispatch_delay_ms"`
	LatencyMS       float64 `json:"latency_ms"`
	Status          int     `json:"status"`
	Cache           string  `json:"cache,omitempty"`
	Account         string  `json:"account"`
	Error           string  `json:"error,omitempty"`
}

type summary struct {
	P50            float64        `json:"p50_ms"`
	P95            float64        `json:"p95_ms"`
	P99            float64        `json:"p99_ms"`
	Throughput     float64        `json:"throughput_rps"`
	ErrorRate      float64        `json:"error_rate"`
	Cache          map[string]int `json:"cache"`
	Status         map[int]int    `json:"status"`
	ElapsedSeconds float64        `json:"elapsed_seconds"`
}

type result struct {
	Scenario    scenario        `json:"scenario"`
	Summary     summary         `json:"summary"`
	Samples     []sample        `json:"samples"`
	StatsBefore json.RawMessage `json:"stats_before_fault"`
	StatsAfter  json.RawMessage `json:"stats_after_load"`
}

const hotAccounts = 12
const healthyLatencyMS = 5
const slowLatencyMS = 2000

func benchmark(ctx context.Context, bin string, port, rate int, duration time.Duration, path string) error {
	report := struct {
		Started          time.Time `json:"started"`
		GoVersion        string    `json:"go_version"`
		OS               string    `json:"os"`
		Arch             string    `json:"arch"`
		Rate             int       `json:"offered_rps"`
		DurationSeconds  float64   `json:"offered_seconds"`
		BackendLatencyMS int       `json:"healthy_backend_latency_ms"`
		SlowLatencyMS    int       `json:"slow_backend_latency_ms"`
		Results          []result  `json:"results"`
	}{
		Started: time.Now().UTC(), GoVersion: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH,
		Rate: rate, DurationSeconds: duration.Seconds(), BackendLatencyMS: healthyLatencyMS, SlowLatencyMS: slowLatencyMS,
	}
	for _, s := range []scenario{
		{"baseline", false, false, "none"},
		{"healthy_cache", true, false, "none"},
		{"slow_unprotected", false, false, "slow"},
		{"slow_protected", true, true, "slow"},
		{"down_protected", true, true, "killed"},
	} {
		r, err := runScenario(ctx, bin, port, rate, duration, s)
		if err != nil {
			return fmt.Errorf("%s: %w", s.Name, err)
		}
		report.Results = append(report.Results, r)
		m := r.Summary
		fmt.Printf("%-19s p50=%7.2fms p95=%7.2fms p99=%7.2fms %7.2f req/s errors=%5.2f%% cache=%v status=%v\n",
			s.Name, m.P50, m.P95, m.P99, m.Throughput, 100*m.ErrorRate, m.Cache, m.Status)
	}

	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0644)
}

func runScenario(ctx context.Context, bin string, port, rate int, duration time.Duration, s scenario) (result, error) {
	result := result{Scenario: s}
	ttl, total := "0s", "8s"
	if s.Cache {
		ttl = "1s"
	}
	if s.Protection {
		total = "450ms"
	}
	proxyEnv := []string{
		fmt.Sprintf("BYPASS_PROTECTION=%t", !s.Protection), "CACHE_TTL=" + ttl, "CACHE_STALE=30s", "CACHE_SIZE=2048",
		"TOTAL_TIMEOUT=" + total, "CONNECT_TIMEOUT=100ms", "READ_TIMEOUT=150ms", "RETRIES=2",
		"RETRY_BACKOFF=20ms", "RETRY_BACKOFF_MAX=80ms", "BREAKER_FAILURES=3", "BREAKER_WAIT=1s",
		"MAX_IN_FLIGHT=8", "HEALTH_INTERVAL=250ms", "HEALTH_TIMEOUT=100ms",
	}
	backendEnv := []string{fmt.Sprintf("BACKEND_LATENCY_MS=%d", healthyLatencyMS), "BACKEND_ERROR_RATE=0",
		"BACKEND_DOWN=false", "ACCOUNTS_JOURNAL="}
	logfile, err := os.CreateTemp(bin, s.Name+"-*.log")
	if err != nil {
		return result, err
	}
	defer logfile.Close()
	t, err := launch(ctx, bin, port, proxyEnv, backendEnv, logfile)
	if err != nil {
		_, _ = logfile.Seek(0, io.SeekStart)
		message, _ := io.ReadAll(logfile)
		return result, fmt.Errorf("launch: %w\n%s", err, message)
	}
	defer t.stop()

	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		MaxIdleConnsPerHost: 512, MaxIdleConns: 512, IdleConnTimeout: 15 * time.Second,
	}}
	defer client.CloseIdleConnections()
	for i := 1; i <= hotAccounts; i++ {
		if _, err := exchange(ctx, client, "GET", fmt.Sprintf("%s/accounts/ACC-%d", t.public, i), nil, http.StatusOK); err != nil {
			return result, err
		}
	}

	// Warm load uses separate keys so hot entries expire close to the fault boundary.
	warmup := make([]sample, 0, rate)
	warmStart := time.Now()
	var active sync.WaitGroup
	for i := range rate {
		warmup = append(warmup, sample{Account: fmt.Sprintf("ACC-%d", 1000000+i)})
	}
	if err := dispatch(ctx, client, t.public, warmStart, time.Second, warmup, &active); err != nil {
		active.Wait()
		return result, err
	}
	defer active.Wait()
	if err := sleepUntil(ctx, warmStart.Add(time.Second)); err != nil {
		return result, err
	}
	result.StatsBefore, err = exchange(ctx, client, "GET", t.public+"/stats", nil, http.StatusOK)
	if err != nil {
		return result, err
	}
	switch s.Fault {
	case "slow":
		if _, err := exchange(ctx, client, "PUT", t.urls[0]+"/admin/faults",
			[]byte(fmt.Sprintf("{\"latency_ms\":%d}", slowLatencyMS)), http.StatusNoContent); err != nil {
			return result, err
		}
	case "killed":
		t.backends[0].stop()
	}

	count := int(duration.Nanoseconds() * int64(rate) / int64(time.Second))
	result.Samples = make([]sample, count)
	for i := range result.Samples {
		account := 100 + i
		if i%4 != 3 {
			account = 1 + (i/4*3+i%4)%hotAccounts
		}
		result.Samples[i].Account = fmt.Sprintf("ACC-%d", account)
	}
	start := time.Now()
	var measured sync.WaitGroup
	err = dispatch(ctx, client, t.public, start, duration, result.Samples, &measured)
	measured.Wait()
	if err != nil {
		return result, err
	}
	elapsed := time.Since(start)
	result.Summary = summarize(result.Samples, elapsed)
	result.StatsAfter, err = exchange(ctx, client, "GET", t.public+"/stats", nil, http.StatusOK)
	return result, err
}

func dispatch(ctx context.Context, client *http.Client, target string, start time.Time, window time.Duration, samples []sample, active *sync.WaitGroup) error {
	for i := range samples {
		at := start.Add(time.Duration(i) * window / time.Duration(len(samples)))
		if err := sleepUntil(ctx, at); err != nil {
			return err
		}
		active.Add(1)
		go func(s *sample) {
			defer active.Done()
			s.ScheduledMS = milliseconds(at.Sub(start))
			s.DispatchDelayMS = milliseconds(time.Since(at))
			req, _ := http.NewRequestWithContext(ctx, "GET", target+"/accounts/"+s.Account, nil)
			response, err := client.Do(req)
			if err == nil {
				s.Status = response.StatusCode
				s.Cache = response.Header.Get("X-Cache")
				_, err = io.Copy(io.Discard, response.Body)
				response.Body.Close()
			}
			if err != nil {
				s.Error = err.Error()
			}
			s.LatencyMS = milliseconds(time.Since(at))
		}(&samples[i])
	}
	return nil
}

func milliseconds(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func sleepUntil(ctx context.Context, at time.Time) error {
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func exchange(ctx context.Context, client *http.Client, method, target string, body []byte, want int) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	response, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != want {
		return nil, fmt.Errorf("%s %s: status %d", method, target, response.StatusCode)
	}
	return data, nil
}

func summarize(samples []sample, elapsed time.Duration) summary {
	m := summary{Cache: make(map[string]int), Status: make(map[int]int), ElapsedSeconds: elapsed.Seconds()}
	latencies := make([]float64, 0, len(samples))
	failures := 0
	for _, s := range samples {
		m.Cache[s.Cache]++
		m.Status[s.Status]++
		latencies = append(latencies, s.LatencyMS)
		if s.Error != "" || s.Status < 200 || s.Status >= 300 {
			failures++
		}
	}
	sort.Float64s(latencies)
	percentile := func(p int) float64 { return latencies[(len(latencies)*p+99)/100-1] }
	m.P50, m.P95, m.P99 = percentile(50), percentile(95), percentile(99)
	m.Throughput = float64(len(samples)) / elapsed.Seconds()
	m.ErrorRate = float64(failures) / float64(len(samples))
	return m
}
