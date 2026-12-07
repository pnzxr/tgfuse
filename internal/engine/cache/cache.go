package cache

import (
	"sync/atomic"
	"time"

	"github.com/pnzxr/tgfuse/internal/config"
)

// Cache is the memory LRU in front of the disk LRU.
type Cache struct {
	mem  *Mem
	disk *Disk

	memHits, diskHits, misses atomic.Int64
	// DiskErrors counts Put failures on disk (full, read-only, deleted dir).
	DiskErrors atomic.Int64
}

// Options sizes the cache. Zero values mean the constants in config/defaults.go:
// 256 MiB of memory and 10% of the free space on the cache drive.
type Options struct {
	Dir       string
	MemBytes  int64
	DiskBytes int64
}

// OpenMem returns a cache that lives in RAM only: nothing touches the disk.
func OpenMem(memBytes int64) *Cache {
	if memBytes <= 0 {
		memBytes = config.DefaultMemCache
	}
	return &Cache{mem: NewMem(memBytes)}
}

// HasDisk reports whether the cache has a disk tier (false for OpenMem).
func (c *Cache) HasDisk() bool { return c.disk != nil }

func Open(o Options) (*Cache, error) {
	if o.MemBytes <= 0 {
		o.MemBytes = config.DefaultMemCache
	}
	d, err := OpenDisk(o.Dir, 1<<62)
	if err != nil {
		return nil, err
	}
	if o.DiskBytes <= 0 {
		// 10% of what the drive offers the cache: free space plus what it already holds.
		free, err := FreeBytes(o.Dir)
		if err != nil {
			return nil, err
		}
		o.DiskBytes = int64(float64(free+d.Used()) * config.DefaultDiskCacheFraction)
	}
	d.SetMax(o.DiskBytes)
	return &Cache{mem: NewMem(o.MemBytes), disk: d}, nil
}

// Expire removes disk blocks stored more than maxAge ago. Blocks in memory are
// not aged; the memory LRU is small and bounded.
func (c *Cache) Expire(maxAge time.Duration) {
	if c.disk != nil {
		c.disk.Expire(maxAge)
	}
}

// Get looks in memory, then on disk (promoting a disk hit to memory), and
// counts a memory hit, disk hit or miss. n is the block's expected length; a
// stored block of any other size counts as a miss.
func (c *Cache) Get(k Key, n int) ([]byte, bool) {
	if b, ok := c.mem.Get(k); ok && len(b) == n {
		c.memHits.Add(1)
		return b, true
	}
	if c.disk == nil {
		c.misses.Add(1)
		return nil, false
	}
	if b, ok := c.disk.Get(k, n); ok {
		c.diskHits.Add(1)
		c.mem.Put(k, b)
		return b, true
	}
	c.misses.Add(1)
	return nil, false
}

// Peek returns the block like Get but without counting, promoting or touching recency.
func (c *Cache) Peek(k Key, n int) ([]byte, bool) {
	if b, ok := c.mem.Get(k); ok && len(b) == n {
		return b, true
	}
	if c.disk == nil {
		return nil, false
	}
	return c.disk.Get(k, n)
}

// Has reports whether the block is cached, without counting or reading it.
func (c *Cache) Has(k Key, n int) bool { return c.mem.Has(k, n) || (c.disk != nil && c.disk.Has(k, n)) }

// Put stores the block in both tiers. A disk failure only costs a future miss.
func (c *Cache) Put(k Key, data []byte) {
	c.mem.Put(k, data)
	if c.disk == nil {
		return
	}
	if err := c.disk.Put(k, data); err != nil {
		c.DiskErrors.Add(1)
	}
}

// PutPrefetch stores a block nobody asked for yet: on disk only, so read-ahead
// cannot push the blocks being played out of memory (the first read of it
// promotes it). If the disk refuses, it goes to memory instead.
func (c *Cache) PutPrefetch(k Key, data []byte) {
	if c.disk == nil {
		c.mem.Put(k, data)
		return
	}
	if err := c.disk.Put(k, data); err != nil {
		c.DiskErrors.Add(1)
		c.mem.Put(k, data)
	}
}

// PutPinned stores a block that LRU eviction must never remove, until
// DropSegment or DropWhere. If the pin budget is full or the disk refuses it
// is cached normally instead, and false is returned.
func (c *Cache) PutPinned(k Key, data []byte) bool {
	if c.disk == nil {
		c.Put(k, data)
		return false
	}
	ok, err := c.disk.PutPinned(k, data)
	if err != nil {
		c.DiskErrors.Add(1)
	}
	if !ok {
		c.Put(k, data)
	}
	return ok
}

// Pinned reports whether the block is pinned on disk.
func (c *Cache) Pinned(k Key) bool { return c.disk != nil && c.disk.Pinned(k) }

// DropSegment removes every block of a deleted segment, pinned ones too.
func (c *Cache) DropSegment(channel, seg int64) { c.DropSegments(channel, []int64{seg}) }

// DropSegments removes the blocks of all the given segments of one channel,
// pinned ones too, in a single pass over both indexes (every pass holds the
// cache's locks, so one pass per segment would stall reads for a whole purge
// batch).
func (c *Cache) DropSegments(channel int64, segs []int64) {
	if len(segs) == 0 {
		return
	}
	set := make(map[int64]struct{}, len(segs))
	for _, s := range segs {
		set[s] = struct{}{}
	}
	c.DropWhere(func(k Key) bool {
		if k.Chan != channel {
			return false
		}
		_, ok := set[k.Seg]
		return ok
	})
}

// DropWhere removes every block, in both tiers, whose key matches.
func (c *Cache) DropWhere(pred func(Key) bool) {
	c.mem.DropWhere(pred)
	if c.disk != nil {
		c.disk.DropWhere(pred)
	}
}

// Dir is the cache directory.
func (c *Cache) Dir() string {
	if c.disk == nil {
		return ""
	}
	return c.disk.dir
}

// Stats are the counters and sizes `tgfuse stats` shows.
type Stats struct {
	MemHits, DiskHits, Misses int64
	MemBytes, DiskBytes       int64
	PinnedBytes               int64
	DiskErrors                int64
}

func (c *Cache) Stats() Stats {
	st := Stats{
		MemHits: c.memHits.Load(), DiskHits: c.diskHits.Load(), Misses: c.misses.Load(),
		MemBytes: c.mem.Used(), DiskErrors: c.DiskErrors.Load(),
	}
	if c.disk != nil {
		st.DiskBytes, st.PinnedBytes = c.disk.Used(), c.disk.PinnedBytes()
	}
	return st
}
