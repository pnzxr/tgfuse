// Package reader serves random-access reads of a stored file: it maps
// (offset, size) to segment blocks, answers from the memory cache, then the
// disk cache, and only then fetches through the pool, filling both. A Stream
// adds per-open-file read-ahead; Warm pins a file's head and tail.
package reader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pnzxr/tgfuse/internal/config"
	"github.com/pnzxr/tgfuse/internal/encrypt"
	"github.com/pnzxr/tgfuse/internal/engine/cache"
	"github.com/pnzxr/tgfuse/internal/engine/chunker"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/pool"
)

// ErrReadTimeout is returned by ReadAt when the blocks did not arrive within
// Source.ReadTimeout. The fetches go on and still fill the cache.
var ErrReadTimeout = errors.New("reader: read timed out")

// File is a snapshot of a ready file's layout, taken at open.
type File struct {
	Size    int64
	SegSize int64
	Segs    []meta.Segment // committed, by index
	Nonce   []byte         // keystream nonce if the file is encrypted, else nil
	KeyID   []byte         // fingerprint of the key it was encrypted with
}

// Encrypted reports whether the file is stored encrypted.
func (f *File) Encrypted() bool { return len(f.Nonce) > 0 }

// OpenFile loads the file's segments from SQLite (never Telegram) and checks
// that they are all committed, match the layout and live in channelID (the
// channel the transports are bound to): the same message id in another
// channel is another document.
func OpenFile(ctx context.Context, db *meta.DB, ino meta.Inode, channelID int64) (*File, error) {
	want, err := chunker.Split(ino.Size, ino.SegSize)
	if err != nil {
		return nil, err
	}
	rows, err := db.Segments(ctx, ino.ID)
	if err != nil {
		return nil, err
	}
	if len(rows) != len(want) {
		return nil, fmt.Errorf("inode %d: database has %d segments, expected %d", ino.ID, len(rows), len(want))
	}
	for i, r := range rows {
		if r.State != meta.SegCommitted || r.Size != want[i].Length || r.MessageID <= 0 {
			return nil, fmt.Errorf("inode %d: segment %d is not a committed %d-byte segment", ino.ID, i, want[i].Length)
		}
		if r.ChannelID != channelID {
			return nil, fmt.Errorf("inode %d: segment %d is stored in channel %d, but channel_id is %d", ino.ID, i, r.ChannelID, channelID)
		}
	}
	return &File{Size: ino.Size, SegSize: ino.SegSize, Segs: rows, Nonce: ino.EncNonce, KeyID: ino.KeyID}, nil
}

// Source reads files through a pool and a cache. Safe for concurrent use.
// The exported tunables default to config/defaults.go; change them right
// after New, before the first read.
type Source struct {
	pool      *pool.Pool
	cache     *cache.Cache
	blockSize int64
	ctx       context.Context // lifetime of fetches; cancelled when the mount goes away

	RAMin, RAMax    int64         // read-ahead window bounds
	Slack           int64         // reads this close to the expected offset still count as sequential
	PinBytes        int64         // head and tail pinned per file
	HedgeFloor      time.Duration // never hedge sooner than this
	HedgeMinSamples int           // fetches seen before hedging starts
	HedgeMaxPercent int           // hedge at most this share of playback fetches
	ReadTimeout     time.Duration // a read waits at most this long for its blocks; 0 means forever

	mu       sync.Mutex
	inflight map[cache.Key]*call
	pins     map[int64]int // message id -> open files using it
	warmed   map[int64]bool

	storeHook func() // tests only: runs just before a fetched block is cached

	key, keyID []byte // encryption key for files stored encrypted; see SetKey

	prefetchSem chan struct{} // read-ahead blocks in flight
	warmSem     chan struct{} // head/tail warm-up blocks in flight; separate, see config.DefaultWarmParallel
	lat         latencies

	reqs, hedged, hedgeWins           atomic.Int64
	prefetchStarted, prefetchCanceled atomic.Int64
}

// New makes a Source. blockSize must be a multiple of the part size so every
// block is a legal ReadRange. Fetches outlive the read that wanted them (a
// block another reader needs next is still worth keeping), and stop with ctx.
func New(ctx context.Context, p *pool.Pool, c *cache.Cache, blockSize int64) *Source {
	return &Source{
		pool: p, cache: c, blockSize: blockSize, ctx: ctx,
		RAMin: config.DefaultReadAheadMin, RAMax: config.DefaultReadAheadMax,
		Slack: config.DefaultReadAheadMin, PinBytes: config.DefaultHeadTailPin,
		HedgeFloor: config.DefaultHedgeFloor, HedgeMinSamples: config.DefaultHedgeMinSamples,
		HedgeMaxPercent: config.DefaultHedgeMaxPercent, ReadTimeout: config.DefaultReadTimeout,
		inflight: map[cache.Key]*call{}, pins: map[int64]int{}, warmed: map[int64]bool{},
		prefetchSem: make(chan struct{}, config.DefaultPrefetchParallel),
		warmSem:     make(chan struct{}, config.DefaultWarmParallel),
	}
}

type blockRef struct {
	seg meta.Segment
	blk int64
	f   *File // for the decryption nonce and the segment size
}

func (r blockRef) key() cache.Key {
	return cache.Key{Chan: r.seg.ChannelID, Seg: r.seg.MessageID, Block: r.blk}
}

// len is the block's length: the block size, less for a segment's last block.
func (r blockRef) length(bs int64) int { return int(min(bs, r.seg.Size-r.blk*bs)) }

// spanBlocks lists the blocks covering file bytes [off, off+length), clamped to the file.
func (s *Source) spanBlocks(f *File, off, length int64) ([]chunker.Span, []blockRef) {
	spans, err := chunker.Map(f.Size, f.SegSize, off, length)
	if err != nil {
		return nil, nil
	}
	var refs []blockRef
	for _, sp := range spans {
		for b := sp.Offset / s.blockSize; b <= (sp.Offset+sp.Length-1)/s.blockSize; b++ {
			refs = append(refs, blockRef{f.Segs[sp.Index], b, f})
		}
	}
	return spans, refs
}

// ReadAt fills dest from file offset off and returns how many bytes it got:
// fewer than len(dest) only at the end of the file, 0 at or past it. These are
// playback reads: top priority, hedged to a second bot when slow.
func (s *Source) ReadAt(ctx context.Context, f *File, dest []byte, off int64) (int, error) {
	if off < 0 || len(dest) == 0 {
		return 0, nil
	}
	if s.ReadTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, s.ReadTimeout, ErrReadTimeout)
		defer cancel()
	}
	spans, refs := s.spanBlocks(f, off, int64(len(dest)))
	data := make([][]byte, len(refs))
	errs := make([]error, len(refs))
	if len(refs) == 1 {
		data[0], errs[0] = s.block(ctx, refs[0])
	} else {
		var wg sync.WaitGroup
		for i, r := range refs {
			wg.Add(1)
			go func() { defer wg.Done(); data[i], errs[i] = s.block(ctx, r) }()
		}
		wg.Wait()
	}
	if err := errors.Join(errs...); err != nil {
		if errors.Is(context.Cause(ctx), ErrReadTimeout) { // not the caller's own cancellation
			return 0, fmt.Errorf("%w after %s", ErrReadTimeout, s.ReadTimeout)
		}
		return 0, err
	}

	n, i := 0, 0
	for _, sp := range spans {
		for b := sp.Offset / s.blockSize; b <= (sp.Offset+sp.Length-1)/s.blockSize; b++ {
			start := b * s.blockSize
			lo := max(sp.Offset, start) - start
			hi := min(sp.Offset+sp.Length, start+int64(len(data[i]))) - start
			n += copy(dest[n:], data[i][lo:hi])
			i++
		}
	}
	return n, nil
}

// block returns one block for a reader waiting on it.
func (s *Source) block(ctx context.Context, r blockRef) ([]byte, error) {
	k, n := r.key(), r.length(s.blockSize)
	if b, ok := s.cache.Get(k, n); ok {
		return b, nil
	}
	return s.wait(ctx, r, pool.Playback, func() ([]byte, bool) { return s.cache.Peek(k, n) })
}

// wait joins or starts a fetch of the block at the given class and waits for
// it. If another reader's priority upgrade replaced the fetch it was waiting
// on, it starts over.
func (s *Source) wait(ctx context.Context, r blockRef, class pool.Class, peek func() ([]byte, bool)) ([]byte, error) {
	for {
		c := s.join(r, class, false)
		if c == nil { // it got cached meanwhile
			if b, ok := peek(); ok {
				return b, nil
			}
			continue
		}
		select {
		case <-c.done:
			if c.err != nil && c.superseded.Load() {
				continue
			}
			return c.data, c.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// call is one fetch of one block, shared by everyone who wants the block.
type call struct {
	done   chan struct{}
	data   []byte
	err    error
	cancel context.CancelFunc
	class  pool.Class
	// A fetch is either started by a bot or superseded by a higher-priority
	// copy, never both: sm makes the two decisions exclusive, so a replaced
	// fetch never reaches the network.
	sm         sync.Mutex
	started    bool
	superseded atomic.Bool
	// Guarded by Source.mu: how many readers and prefetching streams care. A
	// prefetch is only cancelled when no reader joined it.
	demand, owners int
}

// start is called when a bot is about to run the fetch; it fails if the fetch
// was superseded in the meantime.
func (c *call) start() error {
	c.sm.Lock()
	defer c.sm.Unlock()
	if c.superseded.Load() {
		return context.Canceled
	}
	c.started = true
	return nil
}

// trySupersede marks a fetch no bot has started as replaced.
func (c *call) trySupersede() bool {
	c.sm.Lock()
	defer c.sm.Unlock()
	if c.started {
		return false
	}
	c.superseded.Store(true)
	return true
}

// join returns the in-flight fetch of the block, starting one at class if
// there is none. owner marks a prefetching stream (see call) as opposed to a
// reader. A reader at Playback priority that finds a Background fetch which
// no bot has started yet cancels it and starts its own, so playback never
// waits in the background queue. It returns nil if the block is cached by now.
func (s *Source) join(r blockRef, class pool.Class, owner bool) *call {
	k, n := r.key(), r.length(s.blockSize)
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := s.inflight[k]; c != nil {
		if class == pool.Playback && c.class != pool.Playback && c.trySupersede() {
			c.cancel()
			delete(s.inflight, k)
		} else {
			if owner {
				c.owners++
			} else {
				c.demand++
			}
			return c
		}
	} else if s.cache.Has(k, n) {
		return nil
	}
	ctx, cancel := context.WithCancel(s.ctx)
	c := &call{done: make(chan struct{}), cancel: cancel, class: class}
	if owner {
		c.owners = 1
	} else {
		c.demand = 1
	}
	s.inflight[k] = c
	go s.run(ctx, c, r)
	return c
}

// release drops a prefetching stream's interest; with nobody else waiting the
// fetch is cancelled.
func (s *Source) release(c *call) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.owners--; c.owners <= 0 && c.demand <= 0 {
		select {
		case <-c.done:
		default:
			s.prefetchCanceled.Add(1)
			c.cancel()
		}
	}
}

func (s *Source) run(ctx context.Context, c *call, r blockRef) {
	defer c.cancel()
	k, n := r.key(), r.length(s.blockSize)
	if c.class == pool.Playback {
		c.data, c.err = s.fetchHedged(ctx, r, n)
	} else {
		c.data, c.err = s.fetch(ctx, r, n, c.class, nil, func(int) error { return c.start() })
	}
	// Waiters have the block now; the (possibly slow) cache write must not be
	// part of their latency. The call stays in inflight until the block is
	// cached, so a reader that arrives meanwhile joins it instead of fetching
	// the block again.
	close(c.done)
	if c.err == nil {
		if s.storeHook != nil {
			s.storeHook()
		}
		s.mu.Lock()
		wanted := c.demand > 0
		s.mu.Unlock()
		if c.class == pool.Playback || wanted {
			s.cache.Put(k, c.data)
		} else {
			s.cache.PutPrefetch(k, c.data)
		}
	}
	s.mu.Lock()
	if s.inflight[k] == c {
		delete(s.inflight, k)
	}
	s.mu.Unlock()
}

// sliceWriter writes into a fixed buffer and refuses to overflow it.
type sliceWriter struct {
	buf []byte
	n   int
}

func (w *sliceWriter) Write(p []byte) (int, error) {
	if len(p) > len(w.buf)-w.n {
		return 0, errors.New("segment range longer than asked")
	}
	w.n += copy(w.buf[w.n:], p)
	return len(p), nil
}

// fetch reads one block through the pool at the given class. avoid keeps the
// job off those bots; onBot is told which bot is about to run it and may veto it.
func (s *Source) fetch(ctx context.Context, r blockRef, n int, class pool.Class, avoid []int, onBot func(bot int) error) ([]byte, error) {
	// The buffer is allocated only once a bot runs the job: callers waiting in
	// the queue must not each hold a block (that would be most of the memory
	// budget). A retry on another bot reuses it.
	var buf []byte
	err := s.pool.Do(ctx, pool.Job{Class: class, Avoid: avoid, Run: func(ctx context.Context, sl pool.Slot) error {
		if onBot != nil {
			if err := onBot(sl.Bot); err != nil {
				return pool.Permanent(err) // vetoed: do not let the pool retry it
			}
		}
		if buf == nil {
			buf = make([]byte, n)
		}
		w := &sliceWriter{buf: buf} // a retry starts over at the front
		if err := sl.T.ReadRange(ctx, int(r.seg.MessageID), r.blk*s.blockSize, int64(n), w); err != nil {
			return err
		}
		if w.n != n {
			return fmt.Errorf("short read: %d of %d bytes", w.n, n)
		}
		if err := s.decrypt(r, buf); err != nil {
			return pool.Permanent(err) // another try gives the same answer
		}
		sl.Done(int64(n))
		return nil
	}})
	if err != nil {
		return nil, err
	}
	return buf, nil
}

// SetKey gives the Source the key to read encrypted files with. Call it right
// after New, before the first read. With no key, encrypted files fail to open.
func (s *Source) SetKey(key []byte) {
	s.key = key
	if key != nil {
		s.keyID = encrypt.KeyID(key)
	}
}

// CheckKey reports, before any bytes are fetched, whether the Source can read
// the file: false for an encrypted file with no key or the wrong one.
func (s *Source) CheckKey(f *File) error {
	switch {
	case len(f.Nonce) == 0:
		return nil
	case s.key == nil:
		return encrypt.ErrNoKey
	case !bytes.Equal(s.keyID, f.KeyID):
		return encrypt.ErrWrongKey
	}
	return nil
}

// decrypt turns a fetched block into the file's bytes, in place. The cache
// holds the plain bytes, so this happens once per fetch, not once per read.
func (s *Source) decrypt(r blockRef, buf []byte) error {
	if r.f == nil || len(r.f.Nonce) == 0 {
		return nil
	}
	if err := s.CheckKey(r.f); err != nil {
		return err
	}
	st, err := encrypt.Stream(s.key, r.f.Nonce, int64(r.seg.Index)*r.f.SegSize+r.blk*s.blockSize)
	if err != nil {
		return err
	}
	st.XORKeyStream(buf, buf)
	return nil
}

// Pin marks the file's segments as in use until Unpin: the background delete
// leaves their Telegram messages alone, so an open file can be read to the
// end even after it was deleted or renamed. Every Pin needs one Unpin.
func (s *Source) Pin(f *File) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sg := range f.Segs {
		s.pins[sg.MessageID]++
	}
}

func (s *Source) Unpin(f *File) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sg := range f.Segs {
		if s.pins[sg.MessageID]--; s.pins[sg.MessageID] <= 0 {
			delete(s.pins, sg.MessageID)
		}
	}
}

// InUse reports whether an open file still needs the message.
func (s *Source) InUse(msgID int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pins[msgID] > 0
}

// Stats are the counters `tgfuse stats` shows next to the cache's.
type Stats struct {
	Requests          int64 // playback block fetches
	Hedged            int64 // of those, also sent to a second bot
	HedgeWins         int64 // hedges that answered first
	PrefetchStarted   int64
	PrefetchCancelled int64
	P95               time.Duration // recent playback fetch latency, 0 until known
}

func (s *Source) Stats() Stats {
	p95, _ := s.lat.p95()
	return Stats{
		Requests: s.reqs.Load(), Hedged: s.hedged.Load(), HedgeWins: s.hedgeWins.Load(),
		PrefetchStarted: s.prefetchStarted.Load(), PrefetchCancelled: s.prefetchCanceled.Load(), P95: p95,
	}
}
