package reader

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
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

// probe is a bot that records every ReadRange, can delay it, and notices when
// the request is cancelled while waiting.
type probe struct {
	tg.Transport
	delay     atomic.Int64 // ns
	hold      atomic.Pointer[func(id int) bool]
	cancelled atomic.Int32
	mu        sync.Mutex
	reqs      []req
}

type req struct {
	id     int
	off, n int64
}

func (p *probe) ReadRange(ctx context.Context, id int, off, n int64, w io.Writer) error {
	if err := ctx.Err(); err != nil { // cancelled before it left: not a request
		return err
	}
	p.mu.Lock()
	p.reqs = append(p.reqs, req{id, off, n})
	p.mu.Unlock()
	if h := p.hold.Load(); h != nil && (*h)(id) { // hangs until cancelled
		<-ctx.Done()
		p.cancelled.Add(1)
		return ctx.Err()
	}
	if d := time.Duration(p.delay.Load()); d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			p.cancelled.Add(1)
			return ctx.Err()
		}
	}
	return p.Transport.ReadRange(ctx, id, off, n, w)
}

func (p *probe) calls() int { p.mu.Lock(); defer p.mu.Unlock(); return len(p.reqs) }
func (p *probe) log() []req { p.mu.Lock(); defer p.mu.Unlock(); return append([]req(nil), p.reqs...) }

type rig2 struct {
	t      *testing.T
	db     *meta.DB
	pool   *pool.Pool
	probes []*probe
	files  []*File
	data   [][]byte
	src    *Source
	cdir   string
}

const (
	raMin = 2 * block
	raMax = 8 * block
)

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// newRig2 uploads one random file per size (named f0, f1, ...) into a mock
// channel read through nbots probes.
func newRig2(t *testing.T, nbots int, po pool.Options, sizes ...int) *rig2 {
	t.Helper()
	db, err := meta.Open(bg, filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ch := tg.NewMockChannel()
	r := &rig2{t: t, db: db, cdir: t.TempDir()}
	ts := make([]tg.Transport, nbots)
	for i := range ts {
		pr := &probe{Transport: ch.NewBot(part)}
		r.probes = append(r.probes, pr)
		ts[i] = pr
	}
	if r.pool, err = pool.New(ts, po); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.pool.Close)
	e := &transfer.Env{DB: db, P: r.pool, ChannelID: -1001, SegSize: segSize, PartSize: part, Parallel: 2}
	for i, size := range sizes {
		data := make([]byte, size)
		rng := rand.New(rand.NewPCG(uint64(i), 77))
		for j := range data {
			data[j] = byte(rng.UintN(256))
		}
		local := filepath.Join(t.TempDir(), "src")
		os.WriteFile(local, data, 0o644)
		name := fmt.Sprintf("f%d", i)
		if err := transfer.Upload(bg, e, local, name); err != nil {
			t.Fatal(err)
		}
		ino, _ := db.Lookup(bg, meta.RootID, name)
		f, err := OpenFile(bg, db, ino, -1001)
		if err != nil {
			t.Fatal(err)
		}
		r.files, r.data = append(r.files, f), append(r.data, data)
	}
	for _, pr := range r.probes {
		pr.mu.Lock()
		pr.reqs = nil
		pr.mu.Unlock()
	}
	r.src = r.newSource(cache.Options{MemBytes: 1 << 20, DiskBytes: 4 << 20})
	return r
}

// newSource makes a Source over the rig's pool with the small test tunables.
func (r *rig2) newSource(co cache.Options) *Source {
	co.Dir = r.cdir
	ca, err := cache.Open(co)
	if err != nil {
		r.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(bg)
	r.t.Cleanup(cancel)
	s := New(ctx, r.pool, ca, block)
	s.RAMin, s.RAMax, s.Slack, s.PinBytes = raMin, raMax, block, 2*block
	s.HedgeMinSamples, s.HedgeFloor = 10, 20*time.Millisecond
	return s
}

func (r *rig2) totalCalls() int {
	n := 0
	for _, p := range r.probes {
		n += p.calls()
	}
	return n
}

func (r *rig2) setDelay(d time.Duration, bots ...int) {
	for _, b := range bots {
		r.probes[b].delay.Store(int64(d))
	}
}

// holdFrom makes requests for segments with message id >= id hang until they
// are cancelled (earlier ones are served at once).
func (r *rig2) holdFrom(id int) {
	f := func(m int) bool { return m >= id }
	for _, p := range r.probes {
		p.hold.Store(&f)
	}
}

func (r *rig2) cancelled() int {
	n := 0
	for _, p := range r.probes {
		n += int(p.cancelled.Load())
	}
	return n
}

func (r *rig2) readCheck(st *Stream, file int, off int64, n int) {
	r.t.Helper()
	buf := make([]byte, n)
	got, err := st.ReadAt(bg, buf, off)
	data := r.data[file]
	want := data[min(off, int64(len(data))):min(off+int64(n), int64(len(data)))]
	if err != nil || !bytes.Equal(buf[:got], want) {
		r.t.Fatalf("file %d read %d+%d: %v, %d bytes, want %d", file, off, n, err, got, len(want))
	}
}

func (r *rig2) cached(f *File, off, length int64) bool {
	_, refs := r.src.spanBlocks(f, off, length)
	for _, ref := range refs {
		if !r.src.cache.Has(ref.key(), ref.length(block)) {
			return false
		}
	}
	return true
}

func TestSequentialReadsRampTheWindow(t *testing.T) {
	r := newRig2(t, 1, pool.Options{}, 40*segSize+17)
	f := r.files[0]
	st := r.src.NewStream(f)
	defer st.Close()

	var windows []int64
	for off := int64(0); off < 8*1024; off += 1024 {
		r.readCheck(st, 0, off, 1024)
		windows = append(windows, st.Window())
	}
	want := []int64{raMin, 2 * raMin, 4 * raMin, raMax, raMax, raMax, raMax, raMax}
	// first read keeps the minimum, each later sequential read doubles up to the maximum
	want = []int64{raMin, 2 * raMin, 4 * raMin, raMax, raMax, raMax, raMax, raMax}
	for i := range want {
		if windows[i] != want[i] {
			t.Fatalf("windows %v, want %v", windows, want)
		}
	}
	// The data right after the read position arrives without anyone asking for it.
	waitFor(t, "read-ahead", func() bool { return r.cached(f, 8*1024, raMax) })
	if st := r.src.Stats(); st.PrefetchStarted == 0 {
		t.Fatalf("%+v", st)
	}
	// Reading on finds it in the cache, and the whole file reads back right.
	before := r.src.cache.Stats()
	for off := int64(8 * 1024); off < int64(len(r.data[0])); off += 3000 {
		r.readCheck(st, 0, off, 3000)
	}
	after := r.src.cache.Stats()
	if hits := after.MemHits + after.DiskHits - before.MemHits - before.DiskHits; hits < 20 {
		t.Fatalf("only %d cache hits while streaming: %+v", hits, after)
	}
}

func TestSeekCancelsPendingPrefetchAndRestartsSmall(t *testing.T) {
	r := newRig2(t, 1, pool.Options{}, 40*segSize+17)
	r.src.RAMax = 60 * block // a window that keeps read-ahead busy for a while
	f := r.files[0]
	r.holdFrom(int(f.Segs[3].MessageID)) // read-ahead beyond the first segments hangs in flight
	st := r.src.NewStream(f)
	defer st.Close()
	for off := int64(0); off < 5*1024; off += 1024 {
		r.readCheck(st, 0, off, 1024)
	}
	if st.Window() != 16*raMin {
		t.Fatalf("window %d", st.Window())
	}
	waitFor(t, "prefetch pipeline full", func() bool { return len(r.src.prefetchSem) == cap(r.src.prefetchSem) && r.totalCalls() >= 16 })
	if r.cancelled() != 0 {
		t.Fatal("cancelled before the seek")
	}

	seek := int64(30 * segSize)
	r.holdFrom(int(f.Segs[33].MessageID)) // the seek target and what follows it are served
	r.readCheck(st, 0, seek, 1024)
	if st.Window() != raMin {
		t.Fatalf("window after a seek = %d, want %d", st.Window(), raMin)
	}
	// Everything the old window had in flight is cancelled, not left to finish.
	waitFor(t, "cancelled prefetch", func() bool { return r.cancelled() >= 10 && r.src.Stats().PrefetchCancelled >= 10 })
	// Read-ahead restarts at the new position.
	waitFor(t, "read-ahead at the new position", func() bool { return r.cached(f, seek+1024, raMin) })
}

func TestSmallJumpsCountAsSequential(t *testing.T) {
	// The kernel may hand reads over slightly out of order; that is no seek.
	r := newRig2(t, 1, pool.Options{}, 40*segSize)
	st := r.src.NewStream(r.files[0])
	defer st.Close()
	r.readCheck(st, 0, 0, 1024)
	r.readCheck(st, 0, 2048, 1024) // skipped one
	r.readCheck(st, 0, 1024, 1024) // and back
	if st.Window() < 4*raMin {
		t.Fatalf("window %d: reordered reads were taken for seeks", st.Window())
	}
}

func TestTwoFilesAtOnce(t *testing.T) {
	r := newRig2(t, 2, pool.Options{}, 30*segSize+1, 30*segSize+2)
	s0, s1 := r.src.NewStream(r.files[0]), r.src.NewStream(r.files[1])
	defer s0.Close()
	defer s1.Close()
	var wg sync.WaitGroup
	for i, st := range []*Stream{s0, s1} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for off := int64(0); off < int64(len(r.data[i])); off += 2500 {
				buf := make([]byte, 2500)
				n, err := st.ReadAt(bg, buf, off)
				if err != nil || !bytes.Equal(buf[:n], r.data[i][off:min(off+2500, int64(len(r.data[i])))]) {
					t.Errorf("file %d at %d: %v", i, off, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if s0.Window() != raMax || s1.Window() != raMax {
		t.Fatalf("windows %d %d", s0.Window(), s1.Window())
	}
	// A seek in one file leaves the other's read-ahead alone.
	r.readCheck(s1, 1, 5*segSize, 100)
	if s1.Window() != raMin || s0.Window() != raMax {
		t.Fatalf("after a seek in file 1: windows %d %d", s0.Window(), s1.Window())
	}
	// Each stream only prefetched its own file: every request names a segment of f0 or f1.
	own := map[int]bool{}
	for _, f := range r.files {
		for _, sg := range f.Segs {
			own[int(sg.MessageID)] = true
		}
	}
	for _, p := range r.probes {
		for _, q := range p.log() {
			if !own[q.id] {
				t.Fatalf("request for foreign message %d", q.id)
			}
		}
	}
}

func TestCloseCancelsPrefetch(t *testing.T) {
	r := newRig2(t, 1, pool.Options{}, 40*segSize)
	r.src.RAMax = 60 * block
	f := r.files[0]
	r.holdFrom(int(f.Segs[3].MessageID))
	st := r.src.NewStream(f)
	for off := int64(0); off < 5*1024; off += 1024 {
		r.readCheck(st, 0, off, 1024)
	}
	waitFor(t, "prefetch pipeline full", func() bool { return len(r.src.prefetchSem) == cap(r.src.prefetchSem) && r.totalCalls() >= 16 })
	st.Close()
	waitFor(t, "cancellation of everything in flight", func() bool { return r.cancelled() >= 10 })
	waitFor(t, "idle", func() bool {
		r.src.mu.Lock()
		defer r.src.mu.Unlock()
		return len(r.src.inflight) == 0
	})
	n := r.totalCalls()
	time.Sleep(200 * time.Millisecond)
	if r.totalCalls() != n {
		t.Fatalf("requests kept starting after Close: %d -> %d", n, r.totalCalls())
	}
	if len(r.src.prefetchSem) != 0 {
		t.Fatalf("%d prefetch slots leaked", len(r.src.prefetchSem))
	}
}

func TestNeverPrefetchPastEndOfFile(t *testing.T) {
	size := 3*segSize + 1234
	r := newRig2(t, 1, pool.Options{}, size)
	r.src.RAMin, r.src.RAMax = 1<<30, 1<<30 // a window far bigger than the file
	st := r.src.NewStream(r.files[0])
	defer st.Close()
	for off := 0; off < size; off += 4000 {
		r.readCheck(st, 0, int64(off), 4000)
	}
	r.readCheck(st, 0, int64(size)-10, 100)
	waitFor(t, "read-ahead to settle", func() bool {
		n := r.totalCalls()
		time.Sleep(30 * time.Millisecond)
		return r.totalCalls() == n
	})
	segLen := map[int]int64{}
	for _, sg := range r.files[0].Segs {
		segLen[int(sg.MessageID)] = sg.Size
	}
	seen := map[req]bool{}
	for _, q := range r.probes[0].log() {
		if q.off < 0 || q.n <= 0 || q.off+q.n > segLen[q.id] {
			t.Fatalf("request %+v outside its %d-byte segment", q, segLen[q.id])
		}
		if seen[q] {
			t.Fatalf("block fetched twice: %+v", q)
		}
		seen[q] = true
	}
	if len(seen) > 8 { // 4 segments, at most 2 blocks each
		t.Fatalf("%d requests for a file of %d blocks", len(seen), 8)
	}
	if st.Window() != 1<<30 {
		t.Fatalf("window %d", st.Window())
	}
}

func TestSecondOpenIsAPinnedHitWithZeroNetworkCalls(t *testing.T) {
	size := 40 * segSize
	r := newRig2(t, 1, pool.Options{}, size, 40*segSize)
	f := r.files[0]
	refs := r.src.pinRefs(f)
	if len(refs) < 4 {
		t.Fatalf("%d pin blocks", len(refs))
	}
	r.src.Warm(f)
	waitFor(t, "head and tail pinned", func() bool {
		for _, ref := range refs {
			if !r.src.cache.Pinned(ref.key()) {
				return false
			}
		}
		return true
	})
	if got := r.totalCalls(); got == 0 || got > len(refs)+1 {
		t.Fatalf("first open made %d requests for %d blocks", got, len(refs))
	}
	// Reads of the pinned head and tail, without a Stream: its read-ahead would
	// (rightly) fetch the blocks after them.
	headTail := func(s *Source) {
		t.Helper()
		for _, rg := range [][2]int64{{0, 2 * block}, {int64(size) - 2*block, 2 * block}} {
			buf := make([]byte, rg[1])
			n, err := s.ReadAt(bg, f, buf, rg[0])
			if err != nil || !bytes.Equal(buf[:n], r.data[0][rg[0]:rg[0]+rg[1]]) {
				t.Fatalf("read %v: %v", rg, err)
			}
		}
	}

	// Second open, same process: nothing goes over the network.
	n := r.totalCalls()
	r.src.Warm(f)
	headTail(r.src)
	if r.totalCalls() != n {
		t.Fatalf("second open made %d requests", r.totalCalls()-n)
	}

	// Eviction pressure from another file does not touch the pins.
	r2 := r.src.NewStream(r.files[1])
	for off := int64(0); off < int64(len(r.data[1])); off += 5000 {
		r.readCheck(r2, 1, off, 5000)
	}
	r2.Close()
	for _, ref := range refs {
		if !r.src.cache.Pinned(ref.key()) {
			t.Fatalf("pinned block %v was evicted", ref.key())
		}
	}

	// A restart: new cache over the same directory, new Source, same result.
	src2 := r.newSource(cache.Options{MemBytes: 1 << 20, DiskBytes: 4 << 20})
	n = r.totalCalls()
	src2.Warm(f)
	headTail(src2)
	time.Sleep(50 * time.Millisecond)
	if r.totalCalls() != n {
		t.Fatalf("open after restart made %d requests", r.totalCalls()-n)
	}

	// Deleting the file releases the pins.
	for _, sg := range f.Segs {
		r.src.cache.DropSegment(sg.ChannelID, sg.MessageID)
	}
	for _, ref := range refs {
		if r.src.cache.Pinned(ref.key()) || r.src.cache.Has(ref.key(), ref.length(block)) {
			t.Fatal("pin survived the file's deletion")
		}
	}
}

func TestWarmIsRetriedAfterFailure(t *testing.T) {
	r := newRig2(t, 1, pool.Options{}, 10*segSize)
	f := r.files[0]
	r.pool.Close() // every fetch fails now
	r.src.Warm(f)
	waitFor(t, "failed warm to be forgotten", func() bool {
		r.src.mu.Lock()
		defer r.src.mu.Unlock()
		return !r.src.warmed[f.Segs[0].MessageID]
	})
}

func TestSlowBotDoesNotSlowThePlaybackRead(t *testing.T) {
	r := newRig2(t, 2, pool.Options{}, 80*segSize)
	f := r.files[0]
	st := r.src.NewStream(f)
	defer st.Close()
	r.src.RAMin, r.src.RAMax = 1, 1 // no read-ahead: only playback fetches here

	// Warm up the latency picture: every block fetched, a few ms each.
	r.setDelay(5*time.Millisecond, 0, 1)
	blocks := int64(f.Size/block) - 4
	var off int64
	for i := 0; i < 30; i++ {
		r.readCheck(st, 0, off, 1000)
		off += block
	}
	if _, n := r.src.lat.p95(); n < 10 {
		t.Fatalf("%d latency samples", n)
	}
	_ = blocks

	// Whichever bot the pool would pick first turns very slow. Reads must not
	// follow it. (Which one that is depends on how the warm-up reads were
	// spread, so ask the pool, once it is idle, instead of assuming bot 0.)
	firstChoice := func() int {
		waitFor(t, "idle pool", func() bool {
			for _, b := range r.pool.Stats() {
				if b.Inflight != 0 {
					return false
				}
			}
			return true
		})
		if st := r.pool.Stats(); st[1].Speed > st[0].Speed {
			return 1
		}
		return 0
	}
	hedged0 := r.src.Stats().Hedged
	for i := 0; i < 3; i++ {
		slow := firstChoice()
		r.setDelay(3*time.Second, slow)
		start := time.Now()
		r.readCheck(st, 0, off, 1000)
		off += block
		if d := time.Since(start); d > time.Second {
			t.Fatalf("read %d took %v with a slow bot", i, d)
		}
		waitFor(t, "slow request cancelled", func() bool { return r.cancelled() >= i+1 })
		r.setDelay(5*time.Millisecond, slow)
	}
	s := r.src.Stats()
	if s.Hedged-hedged0 < 3 || s.HedgeWins < 3 {
		t.Fatalf("%+v", s)
	}
	// Only the slow requests were cancelled, never the winning ones.
	if r.cancelled() != 3 {
		t.Fatalf("%d requests cancelled, want exactly the 3 slow ones", r.cancelled())
	}
}

func TestHedgingIsCappedAtTenPercent(t *testing.T) {
	r := newRig2(t, 2, pool.Options{}, 100*segSize)
	f := r.files[0]
	st := r.src.NewStream(f)
	defer st.Close()
	r.src.RAMin, r.src.RAMax = 1, 1
	r.setDelay(3*time.Millisecond, 0, 1)
	var off int64
	for i := 0; i < 20; i++ {
		r.readCheck(st, 0, off, 100)
		off += block
	}
	r.setDelay(60*time.Millisecond, 0) // first choice is slow for everything that follows
	for i := 0; i < 60; i++ {
		r.readCheck(st, 0, off, 100)
		off += block
	}
	s := r.src.Stats()
	if s.Hedged == 0 {
		t.Fatalf("never hedged: %+v", s)
	}
	if s.Hedged*10 > s.Requests {
		t.Fatalf("hedged %d of %d requests, more than 10%%", s.Hedged, s.Requests)
	}
}

func TestNoHedgeWithASingleBot(t *testing.T) {
	r := newRig2(t, 1, pool.Options{}, 40*segSize)
	st := r.src.NewStream(r.files[0])
	defer st.Close()
	r.src.RAMin, r.src.RAMax = 1, 1
	var off int64
	for i := 0; i < 15; i++ {
		r.readCheck(st, 0, off, 100)
		off += block
	}
	r.setDelay(50*time.Millisecond, 0)
	r.readCheck(st, 0, off, 100)
	if s := r.src.Stats(); s.Hedged != 0 {
		t.Fatalf("%+v", s)
	}
}

func TestPlaybackJumpsAheadOfQueuedPrefetch(t *testing.T) {
	// One bot, one slot: a background fetch runs, others queue behind it in
	// FIFO order. A reader that needs a queued one must not wait for the rest.
	r := newRig2(t, 1, pool.Options{MaxInflight: 1}, 40*segSize)
	r.setDelay(60*time.Millisecond, 0)
	f := r.files[0]
	ref := func(seg int) blockRef { return blockRef{seg: f.Segs[seg], blk: 0, f: f} }
	a, c, b := ref(10), ref(11), ref(12)
	r.src.join(a, pool.Background, true)
	waitFor(t, "A running", func() bool { return r.totalCalls() == 1 })
	r.src.join(c, pool.Background, true) // queued first
	r.src.join(b, pool.Background, true) // queued second

	buf := make([]byte, 100)
	if _, err := r.src.ReadAt(bg, f, buf, 12*segSize); err != nil { // wants B
		t.Fatal(err)
	}
	if !bytes.Equal(buf, r.data[0][12*segSize:12*segSize+100]) {
		t.Fatal("wrong bytes")
	}
	log := r.probes[0].log()
	if len(log) < 2 || log[0].id != int(a.seg.MessageID) || log[1].id != int(b.seg.MessageID) {
		t.Fatalf("order %+v: the reader's block should come right after the running one", log)
	}
}

// Head/tail warming runs at Background priority, so while uploads or other
// playback keep every bot busy its fetches can wait for a long time. That
// must not take away the slots read-ahead needs: a stream that is playing
// has to keep prefetching while warm-ups of other files are stuck.
func TestStuckWarmUpsDoNotStarveReadAhead(t *testing.T) {
	r := newRig2(t, 1, pool.Options{MaxInflight: 32}, 12*block, 60*block)
	r.src.PinBytes = 20 * block // many blocks per file: more warm-ups than prefetch slots
	f0, f1 := r.files[0], r.files[1]
	r.holdFrom(int(f1.Segs[0].MessageID)) // f1's fetches hang, f0's are served at once

	r.src.Warm(f1)
	waitFor(t, "stuck warm-ups to fill their slots", func() bool {
		return len(r.src.warmSem) == cap(r.src.warmSem)
	})

	st := r.src.NewStream(f0)
	defer st.Close()
	r.readCheck(st, 0, 0, block)
	waitFor(t, "read-ahead to start while warm-ups are stuck", func() bool {
		return r.src.Stats().PrefetchStarted > 0
	})
}

// A seek used to be noticed only after the first read at the new position had
// finished. If read-ahead had every slot of the bot busy (a slow network, a
// held request), that read queued behind the very requests the seek makes
// useless. The seek must drop read-ahead before the read is issued.
func TestSeekDropsReadAheadBeforeTheFirstReadAtTheNewPosition(t *testing.T) {
	r := newRig2(t, 1, pool.Options{MaxInflight: 2}, 40*segSize+17)
	r.src.RAMin, r.src.RAMax = 30*block, 60*block // the first read already starts a long read-ahead
	r.src.ReadTimeout = time.Second
	f := r.files[0]
	hold := int(f.Segs[3].MessageID)
	r.holdFrom(hold) // read-ahead beyond the first segments hangs in flight
	st := r.src.NewStream(f)
	defer st.Close()
	r.readCheck(st, 0, 0, 1024)
	// Both slots of the only bot now hold hung read-ahead requests.
	waitFor(t, "read-ahead holding every slot", func() bool {
		n := 0
		for _, q := range r.probes[0].log() {
			if q.id >= hold {
				n++
			}
		}
		return n >= 2 && r.pool.Stats()[0].Inflight == 2
	})

	seek := int64(30 * segSize)
	r.holdFrom(int(f.Segs[33].MessageID)) // the seek target is served
	buf := make([]byte, 1024)
	if n, err := st.ReadAt(bg, buf, seek); err != nil || !bytes.Equal(buf[:n], r.data[0][seek:seek+int64(n)]) {
		t.Fatalf("read after a seek: %d bytes, %v (it queued behind the old read-ahead)", n, err)
	}
}
