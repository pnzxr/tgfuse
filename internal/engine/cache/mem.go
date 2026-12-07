// Package cache holds file blocks: a byte-bounded in-memory LRU in front of
// an on-disk LRU. Both are best effort: a miss is always legal, and the disk
// part survives its directory being deleted while running.
package cache

import (
	"container/list"
	"sync"
)

// Key names one block: the channel, the segment's Telegram message id (unique
// within the channel, never reused) and the block number inside the segment.
// The channel is part of the key because the same message id in another
// channel is another document.
type Key struct {
	Chan  int64
	Seg   int64
	Block int64
}

// Mem is an LRU bounded by total bytes. Stored slices are shared, never
// copied: callers must not modify what they Put or Get.
type Mem struct {
	mu   sync.Mutex
	max  int64
	used int64
	ll   *list.List // front = most recently used
	m    map[Key]*list.Element
}

type memEnt struct {
	k    Key
	data []byte
}

func NewMem(maxBytes int64) *Mem {
	return &Mem{max: maxBytes, ll: list.New(), m: map[Key]*list.Element{}}
}

func (c *Mem) Get(k Key) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[k]
	if !ok {
		return nil, false
	}
	c.ll.MoveToFront(e)
	return e.Value.(*memEnt).data, true
}

// Put stores data, evicting least recently used blocks to stay within the
// limit. A block larger than the whole limit is not stored.
func (c *Mem) Put(k Key, data []byte) {
	n := int64(len(data))
	if n > c.max {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.m[k]; ok {
		c.used -= int64(len(e.Value.(*memEnt).data))
		c.ll.Remove(e)
	}
	c.m[k] = c.ll.PushFront(&memEnt{k, data})
	c.used += n
	for c.used > c.max {
		old := c.ll.Back()
		ent := old.Value.(*memEnt)
		c.ll.Remove(old)
		delete(c.m, ent.k)
		c.used -= int64(len(ent.data))
	}
}

// Used is the bytes currently held.
func (c *Mem) Used() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.used
}

// Has reports whether a block of exactly n bytes is held, without touching recency.
func (c *Mem) Has(k Key, n int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[k]
	return ok && len(e.Value.(*memEnt).data) == n
}

// DropWhere removes every block whose key matches.
func (c *Mem) DropWhere(pred func(Key) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, e := range c.m {
		if pred(k) {
			c.used -= int64(len(e.Value.(*memEnt).data))
			c.ll.Remove(e)
			delete(c.m, k)
		}
	}
}
