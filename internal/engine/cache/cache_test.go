package cache

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func blk(seed byte, n int) []byte { return bytes.Repeat([]byte{seed}, n) }

func TestMemEvictsLeastRecentlyUsed(t *testing.T) {
	m := NewMem(300)
	m.Put(Key{Seg: 1, Block: 0}, blk(1, 100))
	m.Put(Key{Seg: 1, Block: 1}, blk(2, 100))
	m.Put(Key{Seg: 1, Block: 2}, blk(3, 100))
	m.Get(Key{Seg: 1, Block: 0}) // 0 is now the freshest, 1 the oldest
	m.Put(Key{Seg: 1, Block: 3}, blk(4, 100))
	if _, ok := m.Get(Key{Seg: 1, Block: 1}); ok {
		t.Fatal("least recently used block survived")
	}
	for _, b := range []int64{0, 2, 3} {
		if _, ok := m.Get(Key{Seg: 1, Block: b}); !ok {
			t.Fatalf("block %d evicted", b)
		}
	}
	m.Put(Key{Seg: 9, Block: 9}, blk(0, 301)) // bigger than the whole cache: ignored
	if _, ok := m.Get(Key{Seg: 9, Block: 9}); ok || m.Used() != 300 {
		t.Fatalf("oversize block stored, used %d", m.Used())
	}
	m.Put(Key{Seg: 1, Block: 0}, blk(7, 50)) // replace shrinks the accounting
	if m.Used() != 250 {
		t.Fatalf("used %d", m.Used())
	}
}

func TestDiskEvictsLeastRecentlyUsedAndDeletesFiles(t *testing.T) {
	dir := t.TempDir()
	d, err := OpenDisk(dir, 300)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if err := d.Put(Key{Seg: 5, Block: int64(i)}, blk(byte(i), 100)); err != nil {
			t.Fatal(err)
		}
	}
	d.Get(Key{Seg: 5, Block: 0}, 100)
	d.Put(Key{Seg: 5, Block: 3}, blk(3, 100))
	if _, ok := d.Get(Key{Seg: 5, Block: 1}, 100); ok {
		t.Fatal("LRU block survived")
	}
	if _, err := os.Stat(filepath.Join(dir, "blocks", "05", "5-1")); !os.IsNotExist(err) {
		t.Fatalf("evicted file still on disk: %v", err)
	}
	if got, ok := d.Get(Key{Seg: 5, Block: 3}, 100); !ok || !bytes.Equal(got, blk(3, 100)) || d.Used() != 300 {
		t.Fatalf("ok %v used %d", ok, d.Used())
	}
	if _, ok := d.Get(Key{Seg: 5, Block: 3}, 99); ok { // wrong length is a miss and drops the entry
		t.Fatal("wrong size accepted")
	}
	if d.Used() != 200 {
		t.Fatalf("used %d", d.Used())
	}
}

func TestDiskRestartKeepsFilesAndRecency(t *testing.T) {
	dir := t.TempDir()
	d, _ := OpenDisk(dir, 1000)
	for i := range 4 {
		d.Put(Key{Seg: 7, Block: int64(i)}, blk(byte(i), 100))
		// distinct mtimes: block 0 oldest
		p := filepath.Join(dir, "blocks", "07", fmt.Sprintf("7-%d", i))
		os.Chtimes(p, time.Now(), time.Unix(1_000_000+int64(i), 0))
	}
	// Junk a restart must tolerate: a half-written temp file, a stray file.
	os.WriteFile(filepath.Join(dir, "blocks", "07", ".tmp-123"), []byte("half"), 0o600)
	os.WriteFile(filepath.Join(dir, "blocks", "07", "notes.txt"), []byte("x"), 0o600)

	d2, err := OpenDisk(dir, 300) // smaller limit: the oldest must go
	if err != nil {
		t.Fatal(err)
	}
	if d2.Used() != 300 {
		t.Fatalf("used %d after reopen", d2.Used())
	}
	if _, ok := d2.Get(Key{Seg: 7, Block: 0}, 100); ok {
		t.Fatal("oldest file survived the shrink")
	}
	for _, b := range []int64{1, 2, 3} {
		if got, ok := d2.Get(Key{Seg: 7, Block: b}, 100); !ok || got[0] != byte(b) {
			t.Fatalf("block %d lost over restart", b)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "blocks", "07", ".tmp-123")); !os.IsNotExist(err) {
		t.Fatal("half-written temp file not cleaned up")
	}
	if _, err := os.Stat(filepath.Join(dir, "blocks", "07", "notes.txt")); err != nil {
		t.Fatalf("a file that is not ours was deleted: %v", err)
	}
}

func TestDiskSurvivesDeletedDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	c, err := Open(Options{Dir: dir, MemBytes: 1000, DiskBytes: 10_000})
	if err != nil {
		t.Fatal(err)
	}
	c.Put(Key{Seg: 1, Block: 0}, blk(1, 100))
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	// Memory still answers; the disk part just misses.
	if _, ok := c.Get(Key{Seg: 1, Block: 0}, 100); !ok {
		t.Fatal("memory hit lost")
	}
	if _, ok := c.disk.Get(Key{Seg: 1, Block: 0}, 100); ok {
		t.Fatal("disk hit from a deleted dir")
	}
	// Writing again recreates the directory.
	c.Put(Key{Seg: 1, Block: 1}, blk(2, 100))
	if c.DiskErrors.Load() != 0 {
		t.Fatalf("%d disk errors", c.DiskErrors.Load())
	}
	if _, ok := c.disk.Get(Key{Seg: 1, Block: 1}, 100); !ok {
		t.Fatal("not recreated")
	}
	// Deleting between index and read, with the entry still indexed.
	os.RemoveAll(dir)
	if _, ok := c.Get(Key{Seg: 1, Block: 99}, 100); ok {
		t.Fatal("phantom hit")
	}
	if d := c.disk; d.Used() == 0 { // entry 1,1 is still indexed until read
		t.Fatal("index lost early")
	}
	c2, _ := Open(Options{Dir: dir, MemBytes: 1, DiskBytes: 10_000}) // 1-byte memory: forces disk reads
	c2.Put(Key{Seg: 2, Block: 0}, blk(3, 100))
	os.RemoveAll(dir)
	if _, ok := c2.Get(Key{Seg: 2, Block: 0}, 100); ok {
		t.Fatal("hit after delete")
	}
	if c2.disk.Used() != 0 {
		t.Fatal("dead entry not forgotten")
	}
}

func TestPromotionAndSizeCheck(t *testing.T) {
	c, err := Open(Options{Dir: t.TempDir(), MemBytes: 150, DiskBytes: 10_000})
	if err != nil {
		t.Fatal(err)
	}
	c.Put(Key{Seg: 1, Block: 0}, blk(1, 100))
	c.Put(Key{Seg: 1, Block: 1}, blk(2, 100)) // memory holds only one: block 0 now lives on disk only
	if _, ok := c.mem.Get(Key{Seg: 1, Block: 0}); ok {
		t.Fatal("expected eviction from memory")
	}
	if got, ok := c.Get(Key{Seg: 1, Block: 0}, 100); !ok || got[0] != 1 {
		t.Fatal("disk hit failed")
	}
	if _, ok := c.mem.Get(Key{Seg: 1, Block: 0}); !ok {
		t.Fatal("disk hit not promoted")
	}
	if _, ok := c.Get(Key{Seg: 1, Block: 0}, 64); ok {
		t.Fatal("wrong expected length accepted")
	}
}

func TestAutoSizeIsTenPercentOfFree(t *testing.T) {
	dir := t.TempDir()
	free, err := FreeBytes(dir)
	if err != nil || free <= 0 {
		t.Skipf("no free space info: %v", err)
	}
	c, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	got := c.disk.max
	if want := free / 10; got < want*9/10 || got > want*11/10 { // free space moves while we run
		t.Fatalf("disk budget %d, 10%% of free is %d", got, want)
	}
}

func TestConcurrentUse(t *testing.T) {
	c, err := Open(Options{Dir: t.TempDir(), MemBytes: 2000, DiskBytes: 6000})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 400 {
				k := Key{Seg: int64(g % 4), Block: int64(i % 50)}
				want := blk(byte(k.Seg*50+k.Block), 100)
				if got, ok := c.Get(k, 100); ok && !bytes.Equal(got, want) {
					t.Errorf("%v: wrong content", k)
					return
				}
				c.Put(k, want)
			}
		}()
	}
	wg.Add(1)
	go func() { // someone clears the cache dir meanwhile
		defer wg.Done()
		for range 20 {
			os.RemoveAll(filepath.Join(c.disk.dir, "blocks"))
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
	if c.mem.Used() > 2000 || c.disk.Used() > 6000 || c.disk.Used() < 0 {
		t.Fatalf("limits broken: mem %d disk %d", c.mem.Used(), c.disk.Used())
	}
}

func TestPinnedBlocksSurviveEvictionAndRestart(t *testing.T) {
	dir := t.TempDir()
	c, err := Open(Options{Dir: dir, MemBytes: 1000, DiskBytes: 1000}) // pin budget: 500
	if err != nil {
		t.Fatal(err)
	}
	if !c.PutPinned(Key{Seg: 1, Block: 0}, blk(1, 200)) || !c.PutPinned(Key{Seg: 1, Block: 1}, blk(2, 200)) {
		t.Fatal("pin refused within budget")
	}
	if c.PutPinned(Key{Seg: 1, Block: 2}, blk(3, 200)) { // 600 > 500: cached normally instead
		t.Fatal("pin budget not enforced")
	}
	if c.Pinned(Key{Seg: 1, Block: 2}) {
		t.Fatal("over-budget block is pinned")
	}
	for i := range 40 { // far more than the disk holds
		c.Put(Key{Seg: 9, Block: int64(i)}, blk(byte(i), 200))
	}
	for _, b := range []int64{0, 1} {
		if got, ok := c.disk.Get(Key{Seg: 1, Block: b}, 200); !ok || got[0] != byte(b+1) {
			t.Fatalf("pinned block %d evicted", b)
		}
	}
	if c.disk.Used() > 1000 || c.Stats().PinnedBytes != 400 {
		t.Fatalf("used %d pinned %d", c.disk.Used(), c.Stats().PinnedBytes)
	}

	// Pinned over an unpinned copy replaces it, and plain Put never unpins.
	c.Put(Key{Seg: 2, Block: 0}, blk(7, 100))
	if !c.PutPinned(Key{Seg: 2, Block: 0}, blk(7, 100)) || !c.Pinned(Key{Seg: 2, Block: 0}) {
		t.Fatal("pin over cached copy")
	}
	before := c.disk.Used()
	c.Put(Key{Seg: 2, Block: 0}, blk(7, 100))
	if !c.Pinned(Key{Seg: 2, Block: 0}) || c.disk.Used() != before {
		t.Fatal("Put disturbed a pinned block")
	}

	// A restart still knows what was pinned.
	d2, err := OpenDisk(dir, 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []Key{{Seg: 1, Block: 0}, {Seg: 1, Block: 1}, {Seg: 2, Block: 0}} {
		if !d2.Pinned(k) {
			t.Fatalf("%v lost its pin over restart", k)
		}
	}
	if d2.PinnedBytes() != 500 {
		t.Fatalf("pinned bytes %d", d2.PinnedBytes())
	}
}

func TestDropSegmentRemovesPinnedAndCachedBlocks(t *testing.T) {
	dir := t.TempDir()
	c, _ := Open(Options{Dir: dir, MemBytes: 10_000, DiskBytes: 100_000})
	c.PutPinned(Key{Seg: 5, Block: 0}, blk(1, 100))
	c.Put(Key{Seg: 5, Block: 1}, blk(2, 100))
	c.Put(Key{Seg: 6, Block: 0}, blk(3, 100))
	c.DropSegment(0, 5)
	if c.Has(Key{Seg: 5, Block: 0}, 100) || c.Has(Key{Seg: 5, Block: 1}, 100) || c.Pinned(Key{Seg: 5, Block: 0}) {
		t.Fatal("segment 5 still cached")
	}
	if !c.Has(Key{Seg: 6, Block: 0}, 100) {
		t.Fatal("segment 6 dropped")
	}
	if st := c.Stats(); st.PinnedBytes != 0 || st.DiskBytes != 100 || st.MemBytes != 100 {
		t.Fatalf("%+v", st)
	}
	for _, name := range []string{"5-0p", "5-1"} {
		if _, err := os.Stat(filepath.Join(dir, "blocks", "05", name)); !os.IsNotExist(err) {
			t.Fatalf("%s still on disk", name)
		}
	}
	c.DropWhere(func(Key) bool { return true })
	if c.Has(Key{Seg: 6, Block: 0}, 100) {
		t.Fatal("DropWhere(all) left a block")
	}
}

func TestCountersAndPrefetchGoesToDiskOnly(t *testing.T) {
	c, _ := Open(Options{Dir: t.TempDir(), MemBytes: 10_000, DiskBytes: 100_000})
	if _, ok := c.Get(Key{Seg: 1, Block: 0}, 100); ok {
		t.Fatal("hit on empty cache")
	}
	c.PutPrefetch(Key{Seg: 1, Block: 0}, blk(1, 100))
	if c.mem.Has(Key{Seg: 1, Block: 0}, 100) || !c.disk.Has(Key{Seg: 1, Block: 0}, 100) || !c.Has(Key{Seg: 1, Block: 0}, 100) {
		t.Fatal("prefetch should land on disk only")
	}
	if st := c.Stats(); st.MemHits+st.DiskHits+st.Misses != 1 { // Has and Put do not count
		t.Fatalf("%+v", st)
	}
	c.Get(Key{Seg: 1, Block: 0}, 100) // disk hit, promoted
	c.Get(Key{Seg: 1, Block: 0}, 100) // memory hit
	if st := c.Stats(); st.Misses != 1 || st.DiskHits != 1 || st.MemHits != 1 {
		t.Fatalf("%+v", st)
	}
	if c.Has(Key{Seg: 1, Block: 0}, 99) {
		t.Fatal("Has ignores length")
	}
}

// The same message id in two channels is two different documents: their
// blocks must never answer for each other, in memory or on disk, also after
// a restart.
func TestKeysOfOtherChannelsDoNotCollide(t *testing.T) {
	dir := t.TempDir()
	a, b := Key{Chan: -1001, Seg: 5, Block: 0}, Key{Chan: -1002, Seg: 5, Block: 0}
	c, err := Open(Options{Dir: dir, MemBytes: 1000, DiskBytes: 10_000})
	if err != nil {
		t.Fatal(err)
	}
	c.Put(a, blk(1, 100))
	if _, ok := c.Get(b, 100); ok || c.Has(b, 100) {
		t.Fatal("a block of another channel answered")
	}
	c.PutPinned(b, blk(2, 100))
	if got, ok := c.Get(a, 100); !ok || got[0] != 1 {
		t.Fatal("pinning the other channel's block replaced this one")
	}
	c.DropSegment(-1001, 5)
	if c.Has(a, 100) || !c.Pinned(b) {
		t.Fatal("DropSegment must only drop the given channel's segment")
	}

	c2, err := Open(Options{Dir: dir, MemBytes: 1000, DiskBytes: 10_000})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := c2.Get(b, 100); !ok || got[0] != 2 || !c2.Pinned(b) || c2.Has(a, 100) {
		t.Fatal("channel was lost across a restart")
	}
}

// The purger removes up to 100 messages per batch; their blocks must go in
// one pass over the indexes (each pass holds the cache's locks), not one pass
// per segment.
func TestDropSegmentsRemovesManyInOnePass(t *testing.T) {
	c, err := Open(Options{Dir: t.TempDir(), MemBytes: 1 << 20, DiskBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	for seg := int64(1); seg <= 6; seg++ {
		c.Put(Key{Chan: -1, Seg: seg, Block: 0}, blk(byte(seg), 100))
		c.PutPinned(Key{Chan: -1, Seg: seg, Block: 1}, blk(byte(seg), 100))
	}
	c.Put(Key{Chan: -2, Seg: 2, Block: 0}, blk(9, 100)) // same id, other channel

	c.DropSegments(-1, []int64{2, 3, 5})
	for seg := int64(1); seg <= 6; seg++ {
		gone := seg == 2 || seg == 3 || seg == 5
		for blkNo := int64(0); blkNo < 2; blkNo++ {
			if has := c.Has(Key{Chan: -1, Seg: seg, Block: blkNo}, 100); has == gone {
				t.Errorf("segment %d block %d: present=%v, want %v", seg, blkNo, has, !gone)
			}
		}
	}
	if c.Pinned(Key{Chan: -1, Seg: 3, Block: 1}) || !c.Pinned(Key{Chan: -1, Seg: 4, Block: 1}) {
		t.Fatal("pins dropped wrongly")
	}
	if !c.Has(Key{Chan: -2, Seg: 2, Block: 0}, 100) {
		t.Fatal("another channel's segment was dropped")
	}
	c.DropSegments(-1, nil) // nothing to do, nothing to scan
}

// A Get that finds its file gone (or garbage) forgets the entry it looked at.
// If a Put replaced that entry in the meantime, the new entry must survive:
// forgetting it would drop its accounting and strand its file on disk.
func TestForgetOnlyForgetsTheEntryTheReaderSaw(t *testing.T) {
	d, err := OpenDisk(t.TempDir(), 10_000)
	if err != nil {
		t.Fatal(err)
	}
	k := Key{Chan: -1, Seg: 7, Block: 0}
	if err := d.Put(k, blk(1, 100)); err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	seen := d.m[k].Value.(*diskEnt) // what a Get sees before it reads the file
	d.mu.Unlock()
	if err := d.Put(k, blk(2, 120)); err != nil { // a concurrent Put replaces it
		t.Fatal(err)
	}

	_, file := d.path(k, false)
	d.forget(k, false, seen, 0, file, true) // the stale Get gives up on its read

	if !d.Has(k, 120) || d.Used() != 120 {
		t.Fatalf("the new entry was dropped: has=%v used=%d", d.Has(k, 120), d.Used())
	}
	if got, ok := d.Get(k, 120); !ok || got[0] != 2 {
		t.Fatal("the new block is gone or unreadable")
	}

	// The same entry, still current, is forgotten and its garbage file removed.
	d.mu.Lock()
	cur := d.m[k].Value.(*diskEnt)
	d.mu.Unlock()
	d.forget(k, false, cur, 0, file, true)
	if d.Has(k, 120) || d.Used() != 0 {
		t.Fatalf("a current entry survived: used=%d", d.Used())
	}
	if _, err := os.Stat(file); err == nil {
		t.Fatal("garbage file left behind")
	}
}

func TestDiskExpireRemovesOnlyOldBlocks(t *testing.T) {
	dir := t.TempDir()
	d, err := OpenDisk(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	oldK, newK, pinK := Key{Seg: 1, Block: 0}, Key{Seg: 1, Block: 1}, Key{Seg: 1, Block: 2}
	d.Put(oldK, blk(1, 100))
	d.Put(newK, blk(2, 100))
	if ok, err := d.PutPinned(pinK, blk(3, 100)); !ok || err != nil {
		t.Fatal(ok, err)
	}
	past := time.Now().Add(-7 * time.Hour)
	for _, k := range []Key{oldK, pinK} {
		_, p := d.path(k, k == pinK)
		if err := os.Chtimes(p, past, past); err != nil {
			t.Fatal(err)
		}
	}
	d.Expire(6 * time.Hour)
	if _, ok := d.Get(oldK, 100); ok {
		t.Fatal("old block survived")
	}
	if d.Pinned(pinK) || d.PinnedBytes() != 0 {
		t.Fatal("old pinned block survived")
	}
	if _, ok := d.Get(newK, 100); !ok {
		t.Fatal("fresh block expired")
	}
	if d.Used() != 100 {
		t.Fatalf("used %d, want 100", d.Used())
	}
	if _, p := d.path(oldK, false); fileExists(p) {
		t.Fatal("old file still on disk")
	}
}

func fileExists(p string) bool { _, err := os.Stat(p); return err == nil }

func TestOpenMemNeverTouchesDisk(t *testing.T) {
	c := OpenMem(1 << 20)
	k := Key{Chan: 1, Seg: 2, Block: 3}
	c.Put(k, []byte("abc"))
	c.PutPrefetch(Key{Chan: 1, Seg: 2, Block: 4}, []byte("de"))
	if c.PutPinned(Key{Chan: 1, Seg: 2, Block: 5}, []byte("f")) || c.HasDisk() || c.Dir() != "" {
		t.Fatal("memory-only cache must have no disk and pin nothing")
	}
	if b, ok := c.Get(k, 3); !ok || string(b) != "abc" {
		t.Fatalf("Get = %q, %v", b, ok)
	}
	if _, ok := c.Get(Key{Block: 9}, 1); ok || c.Stats().Misses != 1 {
		t.Fatal("miss not counted")
	}
	c.DropSegment(1, 2)
	c.Expire(0)
	if c.Has(k, 3) {
		t.Fatal("DropSegment left the block")
	}
}
