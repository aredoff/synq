package synq

import (
	"time"
)

var now = time.Now

// TTLCache is a generic cache with automatic expiration of entries.
// It runs a background goroutine for cleanup and is thread-safe.
type TTLCache[K comparable, V any] struct {
	entries        *Map[K, V]
	expirations    *Map[K, time.Time]
	ticker         *time.Ticker
	stop           chan bool
	expireDuration time.Duration
}

// NewTTLCache creates a new TTL cache with the specified expiration and cleanup intervals.
func NewTTLCache[K comparable, V any](expireDuration, cleanupDuration time.Duration) *TTLCache[K, V] {
	// init the container
	container := &TTLCache[K, V]{
		entries:        NewMap[K, V](),
		expirations:    NewMap[K, time.Time](),
		ticker:         time.NewTicker(cleanupDuration),
		stop:           make(chan bool),
		expireDuration: expireDuration,
	}

	// start the container
	container.Start()

	// return the container
	return container
}

// Start begins the background cleanup goroutine.
func (c *TTLCache[K, V]) Start() {
	go func() {
		for {
			select {
			case <-c.ticker.C:
				c.ExpireRecords()
			case <-c.stop:
				return
			}
		}
	}()
}

// Stop terminates the background cleanup goroutine.
func (c *TTLCache[K, V]) Stop() {
	// stop the ticker
	c.ticker.Stop()

	// stop the goroutine
	c.stop <- true
}

// ExpireRecords removes all expired entries from the cache.
func (c *TTLCache[K, V]) ExpireRecords() {
	// check for any records that have expired and delete
	for key, exp := range c.expirations.Copy() {
		if now().After(exp) {
			c.entries.Delete(key)
			c.expirations.Delete(key)
		}
	}
}

// Load retrieves a value from the cache. Does not extend expiration.
func (c *TTLCache[K, V]) Load(key K) (value V, ok bool) {
	return c.entries.Load(key)
}

// Store adds or updates a value in the cache with a new expiration time.
func (c *TTLCache[K, V]) Store(key K, value V) {
	c.entries.Store(key, value)
	c.expirations.Store(key, now().Add(c.expireDuration))
}

// Delete removes a key from the cache.
func (c *TTLCache[K, V]) Delete(key K) {
	c.entries.Delete(key)
	c.expirations.Delete(key)
}

// Renew extends the expiration time for a key without changing its value.
func (c *TTLCache[K, V]) Renew(key K) {
	c.expirations.Store(key, now().Add(c.expireDuration))
}

// Len returns the number of entries in the cache.
func (c *TTLCache[K, V]) Len() int {
	return c.entries.Len()
}

// Copy returns a snapshot of all cache entries.
func (c *TTLCache[K, V]) Copy() map[K]V {
	return c.entries.Copy()
}
