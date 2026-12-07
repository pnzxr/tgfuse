package reader

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pnzxr/tgfuse/internal/engine/cache"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/pool"
	"github.com/pnzxr/tgfuse/internal/tg"
	"github.com/pnzxr/tgfuse/internal/transfer"
)

const (
	part    = 1024
	block   = 4 * part
	segSize = 5000 // not a multiple of the part or block size: segments end mid-part
)

var bg = context.Background()

type counting struct {
	tg.Transport
	reads atomic.Int32
}

func (c *counting) ReadRange(ctx context.Context, id int, off, n int64, w io.Writer) error {
	c.reads.Add(1)
	return c.Transport.ReadRange(ctx, id, off, n, w)
}

type rig struct {
	mock *tg.MockBot
	db   *meta.DB
	src  *Source
	bot  *counting
	file *File
	data []byte
}

// newRig uploads a random file of the given size through the real transfer
// code into a mock channel and returns a Source reading it back.
func newRig(t *testing.T, size int, c cache.Options) *rig { return newRigKey(t, size, c, nil) }

// newRigKey is newRig with the file stored encrypted under key (nil: in the clear).
func newRigKey(t *testing.T, size int, c cache.Options, key []byte) *rig {
	t.Helper()
	db, err := meta.Open(bg, filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	mock := tg.NewMockChannel().NewBot(part)
	bot := &counting{Transport: mock}
	p, err := pool.New([]tg.Transport{bot}, pool.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)

	data := make([]byte, size)
	rng := rand.New(rand.NewPCG(uint64(size), 1))
	for i := range data {
		data[i] = byte(rng.UintN(256))
	}
	local := filepath.Join(t.TempDir(), "src")
	os.WriteFile(local, data, 0o644)
	e := &transfer.Env{DB: db, P: p, ChannelID: -1001, SegSize: segSize, PartSize: part, Parallel: 2, Key: key}
	if err := transfer.Upload(bg, e, local, "f"); err != nil {
		t.Fatal(err)
	}
	ino, err := db.Lookup(bg, meta.RootID, "f")
	if err != nil {
		t.Fatal(err)
	}
	f, err := OpenFile(bg, db, ino, -1001)
	if err != nil {
		t.Fatal(err)
	}
	c.Dir = t.TempDir()
	ca, err := cache.Open(c)
	if err != nil {
		t.Fatal(err)
	}
	bot.reads.Store(0)
	src := New(bg, p, ca, block)
	src.SetKey(key)
	return &rig{mock: mock, db: db, src: src, bot: bot, file: f, data: data}
}

func (r *rig) check(t *testing.T, off int64, n int) {
	t.Helper()
	buf := make([]byte, n)
	got, err := r.src.ReadAt(bg, r.file, buf, off)
	if err != nil {
		t.Fatalf("read %d+%d: %v", off, n, err)
	}
	var want []byte
	if off < int64(len(r.data)) {
		want = r.data[off:min(off+int64(n), int64(len(r.data)))]
	}
	if !bytes.Equal(buf[:got], want) {
		t.Fatalf("read %d+%d: got %d bytes, want %d, content differs", off, n, got, len(want))
	}
}

func TestRandomRangesMatchOriginal(t *testing.T) {
	size := 7*segSize + 123 // 8 segments, short last, many boundaries
	r := newRig(t, size, cache.Options{MemBytes: 3 * block, DiskBytes: 1 << 20})
	rng := rand.New(rand.NewPCG(42, 43))
	for range 600 {
		off := int64(rng.IntN(size + 2000)) // sometimes past EOF
		n := rng.IntN(3*segSize) + 1
		r.check(t, off, n)
	}
}

func TestEdgeCases(t *testing.T) {
	size := 2*segSize + 77
	r := newRig(t, size, cache.Options{MemBytes: 1 << 20, DiskBytes: 1 << 20})
	for _, c := range [][2]int64{
		{0, 1}, {0, int64(size)}, {0, int64(size) + 500}, // whole file, and a read longer than it
		{segSize - 1, 2}, {segSize, 1}, {2*segSize - 1, 2}, // across segment boundaries
		{block - 1, 2}, {block, block}, {segSize - 3, 10},
		{int64(size) - 1, 1}, {int64(size) - 1, 100}, // last byte
		{int64(size), 10}, {int64(size) + 5000, 10}, // at and past EOF
		{0, 0}, // empty read
	} {
		r.check(t, c[0], int(c[1]))
	}
}

func TestEmptyFile(t *testing.T) {
	r := newRig(t, 0, cache.Options{MemBytes: 1 << 20, DiskBytes: 1 << 20})
	r.check(t, 0, 10)
}

func TestCachesAnswerWithoutTelegram(t *testing.T) {
	r := newRig(t, 3*segSize, cache.Options{MemBytes: 1 << 20, DiskBytes: 1 << 20})
	r.check(t, 0, 3*segSize)
	first := r.bot.reads.Load()
	if first == 0 {
		t.Fatal("first read fetched nothing")
	}
	r.check(t, 100, 2*segSize) // memory hits
	r.check(t, 7, 5)
	if r.bot.reads.Load() != first {
		t.Fatalf("cached read went to Telegram: %d -> %d", first, r.bot.reads.Load())
	}

	// Memory too small to hold the file, disk big enough: second pass is disk-only.
	r = newRig(t, 3*segSize, cache.Options{MemBytes: block, DiskBytes: 1 << 20})
	r.check(t, 0, 3*segSize)
	first = r.bot.reads.Load()
	r.check(t, 0, 3*segSize)
	if r.bot.reads.Load() != first {
		t.Fatalf("disk cache missed: %d -> %d", first, r.bot.reads.Load())
	}
}

func TestSurvivesCacheDirDeletedMidRead(t *testing.T) {
	r := newRig(t, 3*segSize, cache.Options{MemBytes: block, DiskBytes: 1 << 20})
	r.check(t, 0, segSize)
	os.RemoveAll(r.src.cache.Dir())
	r.check(t, 0, 3*segSize) // refetched; the directory is recreated on the way
	r.check(t, 100, 3*segSize-200)
}

func TestConcurrentReadersShareFetches(t *testing.T) {
	r := newRig(t, 4*segSize, cache.Options{MemBytes: 2 * block, DiskBytes: 1 << 20})
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(g), 9))
			for range 60 {
				off := int64(rng.IntN(4 * segSize))
				n := rng.IntN(2*segSize) + 1
				buf := make([]byte, n)
				got, err := r.src.ReadAt(bg, r.file, buf, off)
				want := r.data[off:min(off+int64(n), int64(len(r.data)))]
				if err != nil || !bytes.Equal(buf[:got], want) {
					t.Errorf("read %d+%d: %v", off, n, err)
					return
				}
			}
		}()
	}
	wg.Wait()

	// 16 readers wanting the same cold block cause one fetch.
	r = newRig(t, segSize, cache.Options{MemBytes: 1 << 20, DiskBytes: 1 << 20})
	for range 16 {
		wg.Add(1)
		go func() { defer wg.Done(); r.check(t, 0, 100) }()
	}
	wg.Wait()
	if n := r.bot.reads.Load(); n != 1 {
		t.Fatalf("%d fetches for one block", n)
	}
}

func TestCancelledReadReturnsContextError(t *testing.T) {
	r := newRig(t, segSize, cache.Options{MemBytes: 1 << 20, DiskBytes: 1 << 20})
	ctx, cancel := context.WithCancel(bg)
	cancel()
	if _, err := r.src.ReadAt(ctx, r.file, make([]byte, 10), 0); err == nil {
		t.Fatal("expected an error")
	}
}

func TestOpenFileRejectsIncomplete(t *testing.T) {
	r := newRig(t, 2*segSize, cache.Options{MemBytes: 1 << 20, DiskBytes: 1 << 20})
	ino, _ := r.db.Lookup(bg, meta.RootID, "f")
	ino.Size++ // layout no longer matches the segments
	if _, err := OpenFile(bg, r.db, ino, -1001); err == nil {
		t.Fatal("accepted a mismatched layout")
	}
}

func TestOpenFileRejectsOtherChannel(t *testing.T) {
	r := newRig(t, 2*segSize, cache.Options{MemBytes: 1 << 20, DiskBytes: 1 << 20})
	ino, _ := r.db.Lookup(bg, meta.RootID, "f")
	if _, err := OpenFile(bg, r.db, ino, -1001); err != nil {
		t.Fatalf("own channel refused: %v", err)
	}
	// The segments were uploaded to -1001; a mount configured for another
	// channel would read other documents with the same message ids.
	if _, err := OpenFile(bg, r.db, ino, -1002); err == nil {
		t.Fatal("opened a file stored in another channel")
	}
}

// A fetch that waits for the pool must not hold its block buffer yet: with
// many readers and prefetchers queued behind busy bots, buffers allocated up
// front are the largest part of the memory budget. A fetch whose context is
// already done never gets admitted, so it must not allocate at all.
func TestFetchAllocatesOnlyAfterPoolAdmission(t *testing.T) {
	r := newRig(t, segSize, cache.Options{MemBytes: 1 << 20, DiskBytes: 1 << 20})
	ctx, cancel := context.WithCancel(bg)
	cancel()
	ref := blockRef{seg: r.file.Segs[0], blk: 0}
	const n, fetches = 4 << 20, 16

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range fetches {
		if _, err := r.src.fetch(ctx, ref, n, pool.Background, nil, nil); err == nil {
			t.Fatal("a fetch with a cancelled context succeeded")
		}
	}
	runtime.ReadMemStats(&after)
	if got := after.TotalAlloc - before.TotalAlloc; got > n {
		t.Fatalf("%d never-admitted fetches allocated %d MiB; want less than one block", fetches, got>>20)
	}
}

// A read that no bot can answer (every one flooded or hung) must come back as
// an error after a while; a player is better off with EIO than with a read
// that never returns.
func TestReadTimesOutInsteadOfHangingForever(t *testing.T) {
	r := newRig2(t, 1, pool.Options{}, 3*block)
	r.src.ReadTimeout = 100 * time.Millisecond
	r.holdFrom(0) // every request hangs until cancelled

	done := make(chan error, 1)
	go func() {
		_, err := r.src.ReadAt(bg, r.files[0], make([]byte, 10), 0)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrReadTimeout) {
			t.Fatalf("got %v, want ErrReadTimeout", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the read is still hanging")
	}
}

// The caller's own cancellation stays a cancellation, not a timeout.
func TestCancelledReadIsNotATimeout(t *testing.T) {
	r := newRig2(t, 1, pool.Options{}, 3*block)
	r.src.ReadTimeout = time.Minute
	r.holdFrom(0)
	ctx, cancel := context.WithCancel(bg)
	cancel()
	if _, err := r.src.ReadAt(ctx, r.files[0], make([]byte, 10), 0); !errors.Is(err, context.Canceled) || errors.Is(err, ErrReadTimeout) {
		t.Fatalf("got %v", err)
	}
}

// A block is on its way to the reader the moment it arrives; writing it to
// the disk cache (4 MiB, on a possibly slow disk) must not be part of the
// read's latency.
func TestReaderDoesNotWaitForTheCacheWrite(t *testing.T) {
	r := newRig(t, segSize, cache.Options{MemBytes: 1 << 20, DiskBytes: 1 << 20})
	release := make(chan struct{})
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }
	t.Cleanup(free)
	r.src.storeHook = func() { <-release } // the cache write is stuck

	done := make(chan error, 1)
	go func() {
		buf := make([]byte, 100)
		n, err := r.src.ReadAt(bg, r.file, buf, 0)
		if err == nil && !bytes.Equal(buf[:n], r.data[:n]) {
			err = errors.New("wrong bytes")
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the read waits for the cache write")
	}
	free()
}

// An answer that stops halfway leaves a partly filled buffer; the retry must
// start over at the front of it, not append, and the cache must only ever
// see complete blocks.
func TestReadRetriesOverAnAnswerCutMidBlock(t *testing.T) {
	r := newRig(t, 3*segSize, cache.Options{MemBytes: 1 << 20, DiskBytes: 1 << 20})
	r.mock.FailAfterBytes(part/2, 2)
	r.check(t, 0, 3*segSize) // every byte, across segments and the cut blocks
	r.check(t, 0, 3*segSize) // and again, now from the cache
	if r.bot.reads.Load() < 3 {
		t.Fatalf("%d reads: the cut answers were not retried", r.bot.reads.Load())
	}
}

// An encrypted file reads back exactly like a plain one, from any offset,
// across segment and block boundaries; without the right key it does not open.
func TestEncryptedFileReadsLikeAPlainOne(t *testing.T) {
	key := bytes.Repeat([]byte{9}, 32)
	r := newRigKey(t, 5*segSize+321, cache.Options{MemBytes: 8 * block, DiskBytes: 1 << 22}, key)
	if !r.file.Encrypted() {
		t.Fatal("the file was not stored encrypted")
	}
	size := len(r.data)
	for _, c := range [][2]int{{0, 100}, {block - 7, 40}, {segSize - 5, 30}, {2*segSize + 11, 3 * block}, {size - 50, 200}, {7, size - 7}} {
		r.check(t, int64(c[0]), c[1])
	}
	// What Telegram holds is not the file.
	var stored bytes.Buffer
	if err := r.mock.ReadRange(bg, int(r.file.Segs[0].MessageID), 0, part, &stored); err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(stored.Bytes(), r.data[:part]) {
		t.Fatal("the segment is stored in the clear")
	}

	for name, wrong := range map[string][]byte{"no key": nil, "wrong key": bytes.Repeat([]byte{8}, 32)} {
		// A fresh cache: blocks already decrypted stay readable, by design.
		r2 := newRigKey(t, 3*segSize, cache.Options{MemBytes: 8 * block, DiskBytes: 1 << 22}, key)
		r2.src.SetKey(wrong)
		if err := r2.src.CheckKey(r2.file); err == nil {
			t.Fatalf("%s: the file opens", name)
		}
		if _, err := r2.src.ReadAt(bg, r2.file, make([]byte, 10), int64(segSize)); err == nil {
			t.Fatalf("%s: read garbage without an error", name)
		}
	}
}
