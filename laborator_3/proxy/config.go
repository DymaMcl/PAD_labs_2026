package proxy

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	TTL, Stale, Connect, Read, Total, Backoff, BackoffMax, BreakerWait, HealthInterval, HealthTimeout time.Duration
	CacheSize, Retries, BreakerFailures, InFlight                                                     int
	BypassProtection                                                                                  bool
}

func FromEnv() (Config, error) {
	c := Config{
		TTL: time.Second, Stale: 30 * time.Second, Connect: 100 * time.Millisecond,
		Read: 150 * time.Millisecond, Total: 450 * time.Millisecond, Backoff: 20 * time.Millisecond,
		BackoffMax: 80 * time.Millisecond, BreakerWait: time.Second, HealthInterval: 250 * time.Millisecond,
		HealthTimeout: 100 * time.Millisecond, CacheSize: 2048, Retries: 2, BreakerFailures: 3, InFlight: 16,
	}
	for name, target := range map[string]*time.Duration{
		"CACHE_TTL": &c.TTL, "CACHE_STALE": &c.Stale, "CONNECT_TIMEOUT": &c.Connect,
		"READ_TIMEOUT": &c.Read, "TOTAL_TIMEOUT": &c.Total, "RETRY_BACKOFF": &c.Backoff,
		"RETRY_BACKOFF_MAX": &c.BackoffMax, "BREAKER_WAIT": &c.BreakerWait,
		"HEALTH_INTERVAL": &c.HealthInterval, "HEALTH_TIMEOUT": &c.HealthTimeout,
	} {
		if raw, ok := os.LookupEnv(name); ok {
			value, err := time.ParseDuration(raw)
			if err != nil || value < 0 {
				return c, fmt.Errorf("invalid %s", name)
			}
			*target = value
		}
	}
	for name, target := range map[string]*int{
		"CACHE_SIZE": &c.CacheSize, "RETRIES": &c.Retries, "BREAKER_FAILURES": &c.BreakerFailures,
		"MAX_IN_FLIGHT": &c.InFlight,
	} {
		if raw, ok := os.LookupEnv(name); ok {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 0 {
				return c, fmt.Errorf("invalid %s", name)
			}
			*target = value
		}
	}
	if raw, ok := os.LookupEnv("BYPASS_PROTECTION"); ok {
		value, err := strconv.ParseBool(raw)
		if err != nil {
			return c, fmt.Errorf("invalid BYPASS_PROTECTION")
		}
		c.BypassProtection = value
	}
	if c.Retries > 10 || c.Read == 0 || c.Connect == 0 || c.Total == 0 ||
		c.Backoff == 0 || c.BackoffMax < c.Backoff || c.BreakerWait == 0 ||
		c.HealthInterval == 0 || c.HealthTimeout == 0 || c.BreakerFailures == 0 ||
		c.InFlight == 0 || c.CacheSize == 0 {
		return c, fmt.Errorf("invalid proxy limits")
	}
	return c, nil
}
