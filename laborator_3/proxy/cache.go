package proxy

import (
	"container/list"
	"sync"
	"time"
)

type entry struct {
	key    string
	body   []byte
	stored time.Time
}

type cache struct {
	mu    sync.Mutex
	epoch uint64
	items map[string]*list.Element
	lru   list.List
}

func (c *cache) get(key string, now time.Time, cfg Config) (entry, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cfg.TTL > 0 {
		if el := c.items[key]; el != nil {
			value := el.Value.(entry)
			if now.Before(value.stored.Add(cfg.TTL).Add(cfg.Stale)) {
				c.lru.MoveToFront(el)
				return value, c.epoch
			}
			c.lru.Remove(el)
			delete(c.items, key)
		}
	}
	return entry{}, c.epoch
}

func (c *cache) put(value entry, epoch uint64, cfg Config) {
	if cfg.TTL == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.epoch != epoch {
		return
	}
	if el := c.items[value.key]; el != nil {
		el.Value = value
		c.lru.MoveToFront(el)
		return
	}
	if c.lru.Len() >= cfg.CacheSize {
		oldest := c.lru.Back()
		delete(c.items, oldest.Value.(entry).key)
		c.lru.Remove(oldest)
	}
	c.items[value.key] = c.lru.PushFront(value)
}

func (c *cache) stale(value entry, epoch uint64, cfg Config) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.epoch == epoch && value.body != nil && time.Now().Before(value.stored.Add(cfg.TTL).Add(cfg.Stale))
}

func (c *cache) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.epoch++
	clear(c.items)
	c.lru.Init()
}
