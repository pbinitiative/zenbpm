package partition

import (
	"math"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/simplelru"
)

type ttlCacheEntry[V any] struct {
	value     V
	expiresAt time.Time
}

// ttlCache expires entries when they are read and opportunistically sweeps
// expired entries on writes. Positive-size caches remain size-bounded; a zero
// size preserves the previous unlimited-cache behavior without retaining an
// ever-growing set of expired entries while writes continue.
//
// This replaces expirable.LRU from hashicorp/golang-lru/v2 v2.0.7, whose
// cleanup goroutine cannot be stopped. Upstream main already provides
// expirable.LRU.Close, but that fix has not been released yet. Once it is part
// of a stable release, consider switching back to the upstream implementation.
type ttlCache[K comparable, V any] struct {
	mu    sync.Mutex
	cache *simplelru.LRU[K, ttlCacheEntry[V]]
	ttl   time.Duration
	now   func() time.Time
	// nextExpiration avoids scanning the cache on every Add while still
	// reclaiming expired, unread entries when writes continue.
	nextExpiration time.Time
	// generation counts the removals, by which AddIfUnchanged tells a value
	// read before a removal (see Generation).
	generation uint64
}

func newTTLCache[K comparable, V any](size int, ttl time.Duration) (*ttlCache[K, V], error) {
	if size == 0 {
		size = math.MaxInt
	}
	cache, err := simplelru.NewLRU[K, ttlCacheEntry[V]](size, nil)
	if err != nil {
		return nil, err
	}
	return &ttlCache[K, V]{
		cache: cache,
		ttl:   ttl,
		now:   time.Now,
	}, nil
}

func (c *ttlCache[K, V]) Add(key K, value V) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.addLocked(key, value)
}

// Generation is what AddIfUnchanged compares with: taken before the value to
// cache is read from where it is stored, it tells whether an entry was removed
// since, as one is whose stored value changes.
func (c *ttlCache[K, V]) Generation() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.generation
}

// AddIfUnchanged adds the value unless an entry was removed since generation
// was taken (Generation): the value may have been read before a change which
// the removal stands for, and would outlive it in the cache.
func (c *ttlCache[K, V]) AddIfUnchanged(generation uint64, key K, value V) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation == generation {
		c.addLocked(key, value)
	}
}

func (c *ttlCache[K, V]) addLocked(key K, value V) bool {
	now := c.now()
	entry := ttlCacheEntry[V]{value: value}
	if c.ttl > 0 {
		entry.expiresAt = now.Add(c.ttl)
	}

	if !c.nextExpiration.IsZero() && !now.Before(c.nextExpiration) {
		c.removeExpiredLocked(now)
	}
	evicted := c.cache.Add(key, entry)
	if !entry.expiresAt.IsZero() && (c.nextExpiration.IsZero() || entry.expiresAt.Before(c.nextExpiration)) {
		c.nextExpiration = entry.expiresAt
	}
	return evicted
}

func (c *ttlCache[K, V]) Get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.cache.Get(key)
	if !ok {
		var zero V
		return zero, false
	}
	if !entry.expiresAt.IsZero() && !c.now().Before(entry.expiresAt) {
		c.cache.Remove(key)
		var zero V
		return zero, false
	}
	return entry.value, true
}

// Remove removes the entry of the key, and keeps a value read before from
// being added by AddIfUnchanged.
func (c *ttlCache[K, V]) Remove(key K) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	c.cache.Remove(key)
}

// Purge removes every entry, and keeps a value read before from being added by
// AddIfUnchanged.
func (c *ttlCache[K, V]) Purge() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	c.cache.Purge()
	c.nextExpiration = time.Time{}
}

// removeExpiredLocked sweeps the whole cache while holding c.mu. That is fine
// for the process and decision definition caches this type was written for,
// where the number of entries stays small; reconsider the sweep before reusing
// ttlCache for a large or write heavy cache.
func (c *ttlCache[K, V]) removeExpiredLocked(now time.Time) {
	c.nextExpiration = time.Time{}
	for _, key := range c.cache.Keys() {
		entry, ok := c.cache.Peek(key)
		if !ok || entry.expiresAt.IsZero() {
			continue
		}
		if !now.Before(entry.expiresAt) {
			c.cache.Remove(key)
			continue
		}
		if c.nextExpiration.IsZero() || entry.expiresAt.Before(c.nextExpiration) {
			c.nextExpiration = entry.expiresAt
		}
	}
}
