package proxy

import (
	"log"
	"sync"
	"time"
)

type breaker struct {
	mu         sync.Mutex
	state      string
	failures   int
	generation uint64
	opened     time.Time
}

func (b *breaker) transition(name, state string) {
	log.Printf("backend=%s breaker=%s->%s", name, b.state, state)
	b.state = state
	b.generation++
	b.failures = 0
	if state == "open" {
		b.opened = time.Now()
	}
}

func (b *breaker) acquire(name string, wait time.Duration) (uint64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case "open":
		if time.Since(b.opened) < wait {
			return 0, false
		}
		b.transition(name, "half-open")
	case "half-open":
		return 0, false
	}
	return b.generation, true
}

func (b *breaker) complete(name string, generation uint64, failed, canceled bool, threshold int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.generation != generation {
		return
	}
	if b.state == "half-open" {
		if failed || canceled {
			b.transition(name, "open")
		} else {
			b.transition(name, "closed")
		}
		return
	}
	if canceled {
		return
	}
	if !failed {
		b.failures = 0
		return
	}
	b.failures++
	if b.failures >= threshold {
		b.transition(name, "open")
	}
}
