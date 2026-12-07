package reader

import (
	"context"
	"sync"

	"github.com/pnzxr/tgfuse/internal/engine/cache"
	"github.com/pnzxr/tgfuse/internal/pool"
)

// Stream is one open file's read-ahead state. Reads that continue where the
// last one ended make it prefetch the following bytes at background priority,
// with a window that starts at RAMin and doubles with every sequential read
// up to RAMax. A read elsewhere (a seek) cancels what is still pending and
// starts over at RAMin. It never prefetches past the end of the file.
type Stream struct {
	s *Source
	f *File

	mu      sync.Mutex
	next    int64 // end of the furthest read so far; -1 before the first
	window  int64
	aheadTo int64 // file offset up to which prefetch was requested
	pctx    context.Context
	pcancel context.CancelFunc
	closed  bool
	wg      sync.WaitGroup // prefetch workers
}

// NewStream starts read-ahead state for an open file. Close it when the file is closed.
func (s *Source) NewStream(f *File) *Stream {
	st := &Stream{s: s, f: f, next: -1, window: s.RAMin}
	st.pctx, st.pcancel = context.WithCancel(s.ctx)
	return st
}

// Window is the current read-ahead window in bytes.
func (st *Stream) Window() int64 {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.window
}

// ReadAt is Source.ReadAt plus read-ahead bookkeeping.
func (st *Stream) ReadAt(ctx context.Context, dest []byte, off int64) (int, error) {
	st.dropOnSeek(off) // before the read: it must not queue behind read-ahead the seek made useless
	n, err := st.s.ReadAt(ctx, st.f, dest, off)
	if err == nil && n > 0 {
		st.advance(off, int64(n))
	}
	return n, err
}

// dropOnSeek cancels pending read-ahead if a read at off is not a
// continuation, and resets the stream to its first-read state (window at its
// minimum, nothing requested ahead), which advance then continues from.
func (st *Stream) dropOnSeek(off int64) {
	s := st.s
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.closed || st.next < 0 || (off >= st.next-s.Slack && off <= st.next+s.Slack) {
		return
	}
	st.pcancel()
	st.pctx, st.pcancel = context.WithCancel(s.ctx)
	st.window, st.aheadTo, st.next = s.RAMin, 0, -1
}

func (st *Stream) advance(off, n int64) {
	s := st.s
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.closed {
		return
	}
	end := off + n
	switch {
	case st.next < 0: // first read: the window is already at its minimum
		st.next = end
	case off >= st.next-s.Slack && off <= st.next+s.Slack:
		// Sequential. The kernel may deliver neighbouring reads out of order,
		// hence the slack.
		st.window = min(st.window*2, s.RAMax)
		st.next = max(st.next, end)
	default: // a seek
		st.pcancel()
		st.pctx, st.pcancel = context.WithCancel(s.ctx)
		st.window, st.aheadTo, st.next = s.RAMin, 0, end
	}
	from, to := max(end, st.aheadTo), min(end+st.window, st.f.Size)
	if from >= to {
		return
	}
	st.aheadTo = to
	_, refs := s.spanBlocks(st.f, from, to-from)
	ctx := st.pctx
	st.wg.Add(1)
	go func() {
		defer st.wg.Done()
		st.prefetch(ctx, refs)
	}()
}

// prefetch starts the blocks in order, never more than the Source allows in
// flight, and stops as soon as ctx is cancelled.
func (st *Stream) prefetch(ctx context.Context, refs []blockRef) {
	s := st.s
	for _, r := range refs {
		if s.cache.Has(r.key(), r.length(s.blockSize)) {
			continue
		}
		select {
		case s.prefetchSem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		c := s.join(r, pool.Background, true)
		if c == nil {
			<-s.prefetchSem
			continue
		}
		s.prefetchStarted.Add(1)
		st.wg.Add(1)
		go func() {
			defer st.wg.Done()
			defer func() { <-s.prefetchSem }()
			select {
			case <-c.done:
			case <-ctx.Done():
				s.release(c)
			}
		}()
	}
}

// Close cancels pending prefetch and waits until nothing of it is running.
func (st *Stream) Close() {
	st.mu.Lock()
	st.closed = true
	st.pcancel()
	st.mu.Unlock()
	st.wg.Wait()
}

// pinRefs are the blocks holding the first and last PinBytes of the file.
func (s *Source) pinRefs(f *File) []blockRef {
	if f.Size == 0 {
		return nil
	}
	seen := map[cache.Key]bool{}
	var out []blockRef
	for _, off := range []int64{0, max(0, f.Size-s.PinBytes)} {
		_, refs := s.spanBlocks(f, off, min(s.PinBytes, f.Size-off))
		for _, r := range refs {
			if !seen[r.key()] {
				seen[r.key()] = true
				out = append(out, r)
			}
		}
	}
	return out
}

// Warm fetches the head and tail of the file in the background and pins them
// in the disk cache, so opening it again (even after a restart) starts
// playing without touching the network. Calling it for a file already warmed
// by this process does nothing.
func (s *Source) Warm(f *File) {
	if !s.cache.HasDisk() || len(f.Segs) == 0 || f.Size == 0 { // pins live on disk
		return
	}
	key := f.Segs[0].MessageID
	s.mu.Lock()
	if s.warmed[key] {
		s.mu.Unlock()
		return
	}
	s.warmed[key] = true
	s.mu.Unlock()
	refs := s.pinRefs(f)
	go func() {
		var wg sync.WaitGroup
		var failed bool
		var fmu sync.Mutex
		for _, r := range refs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if !s.pinBlock(r) {
					fmu.Lock()
					failed = true
					fmu.Unlock()
				}
			}()
		}
		wg.Wait()
		if failed { // try again at the next open
			s.mu.Lock()
			delete(s.warmed, key)
			s.mu.Unlock()
		}
	}()
}

// pinBlock makes sure the block is pinned on disk, fetching it if needed. A
// full pin budget is not a failure: the block is simply cached normally.
func (s *Source) pinBlock(r blockRef) bool {
	k, n := r.key(), r.length(s.blockSize)
	if s.cache.Pinned(k) {
		return true
	}
	select {
	case s.warmSem <- struct{}{}:
		defer func() { <-s.warmSem }()
	case <-s.ctx.Done():
		return false
	}
	data, ok := s.cache.Peek(k, n)
	if !ok {
		var err error
		if data, err = s.wait(s.ctx, r, pool.Background, func() ([]byte, bool) { return s.cache.Peek(k, n) }); err != nil {
			return false
		}
	}
	s.cache.PutPinned(k, data)
	return true
}
