// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"container/list"
	"sync"
	"time"
)

// TTLCache is a bounded, goroutine-free LRU cache. Expired entries are removed
// on access, which keeps receiver shutdown deterministic.
type TTLCache[K comparable, V any] struct {
	mu       sync.Mutex
	entries  map[K]*list.Element
	recency  list.List
	capacity int
	ttl      time.Duration
	now      func() time.Time
}

type ttlEntry[K comparable, V any] struct {
	key       K
	value     V
	expiresAt time.Time
}

func NewTTLCache[K comparable, V any](capacity int, ttl time.Duration) *TTLCache[K, V] {
	if capacity < 1 {
		capacity = 1
	}
	return &TTLCache[K, V]{
		entries:  make(map[K]*list.Element, capacity),
		capacity: capacity,
		ttl:      ttl,
		now:      time.Now,
	}
}

func (c *TTLCache[K, V]) Get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	element, ok := c.entries[key]
	if !ok {
		var zero V
		return zero, false
	}
	entry := element.Value.(*ttlEntry[K, V])
	if c.expired(entry) {
		c.remove(element)
		var zero V
		return zero, false
	}
	c.recency.MoveToFront(element)
	return entry.value, true
}

func (c *TTLCache[K, V]) Add(key K, value V) {
	c.mu.Lock()
	defer c.mu.Unlock()

	expiresAt := time.Time{}
	if c.ttl > 0 {
		expiresAt = c.now().Add(c.ttl)
	}
	if element, ok := c.entries[key]; ok {
		entry := element.Value.(*ttlEntry[K, V])
		entry.value = value
		entry.expiresAt = expiresAt
		c.recency.MoveToFront(element)
		return
	}
	element := c.recency.PushFront(&ttlEntry[K, V]{
		key:       key,
		value:     value,
		expiresAt: expiresAt,
	})
	c.entries[key] = element
	if c.recency.Len() > c.capacity {
		c.remove(c.recency.Back())
	}
}

func (c *TTLCache[K, V]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

func (c *TTLCache[K, V]) expired(entry *ttlEntry[K, V]) bool {
	return !entry.expiresAt.IsZero() && !c.now().Before(entry.expiresAt)
}

func (c *TTLCache[K, V]) remove(element *list.Element) {
	entry := element.Value.(*ttlEntry[K, V])
	delete(c.entries, entry.key)
	c.recency.Remove(element)
}
