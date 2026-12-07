package tg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"time"
)

// ErrInjected is the random transient failure MockBot produces.
var ErrInjected = errors.New("injected failure")

// MockChannel is an in-memory channel shared by all MockBots made from it,
// so any bot can read what another uploaded. It keeps whole segments in RAM:
// tests only.
type MockChannel struct {
	mu   sync.Mutex
	next int
	segs map[int][]byte
	caps map[int]string
}

func NewMockChannel() *MockChannel {
	return &MockChannel{segs: map[int][]byte{}, caps: map[int]string{}}
}

// NewBot returns a healthy, zero-latency bot with the given part size.
func (c *MockChannel) NewBot(partSize int64) *MockBot {
	return &MockBot{ch: c, part: partSize, rng: rand.New(rand.NewPCG(1, 2))}
}

// MockBot is a Transport whose behaviour tests control. The random failure
// stream is seeded, so runs are repeatable.
type MockBot struct {
	ch   *MockChannel
	part int64

	mu       sync.Mutex
	latency  time.Duration
	failRate float64
	floods   []time.Duration // one per upcoming call
	cutAfter int64           // bytes a cut call moves before it fails
	cuts     int             // upcoming ReadRange/UploadSegment calls that fail mid-stream
	lost     int             // upcoming UploadSegment calls that store the segment, then fail
	dead     bool
	closed   bool
	rng      *rand.Rand
}

var _ Transport = (*MockBot)(nil)

// SetLatency delays every call by d (cut short by ctx).
func (b *MockBot) SetLatency(d time.Duration) { b.mu.Lock(); b.latency = d; b.mu.Unlock() }

// SetFailRate makes each call fail with ErrInjected with probability p (0..1).
func (b *MockBot) SetFailRate(p float64) { b.mu.Lock(); b.failRate = p; b.mu.Unlock() }

// QueueFlood makes the next n calls fail with FloodWaitError{wait}.
func (b *MockBot) QueueFlood(n int, wait time.Duration) {
	b.mu.Lock()
	for ; n > 0; n-- {
		b.floods = append(b.floods, wait)
	}
	b.mu.Unlock()
}

// FailAfterBytes makes the next n ReadRange/UploadSegment calls fail with
// ErrInjected after moving only the first `bytes` bytes: the writer has been
// given a partial answer, or the reader has been partly consumed. Real
// connections break like this; failures at the start of a call (SetFailRate)
// never exercise a retry over partly written data.
func (b *MockBot) FailAfterBytes(bytes int64, n int) {
	b.mu.Lock()
	b.cutAfter, b.cuts = bytes, n
	b.mu.Unlock()
}

// FailAfterSend makes the next n UploadSegment calls store the segment and
// then fail with ErrInjected, like a send whose response was lost: the caller
// cannot know the message exists.
func (b *MockBot) FailAfterSend(n int) {
	b.mu.Lock()
	b.lost = n
	b.mu.Unlock()
}

// takeCut reports whether this call is cut short, and after how many bytes.
func (b *MockBot) takeCut() (int64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cuts == 0 {
		return 0, false
	}
	b.cuts--
	return b.cutAfter, true
}

// SetDead flips the dead-bot switch: while on, every call returns ErrBotDead.
func (b *MockBot) SetDead(dead bool) { b.mu.Lock(); b.dead = dead; b.mu.Unlock() }

// gate is the common start of every call: closed/dead, latency, flood, failure.
func (b *MockBot) gate(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	closed, dead, lat := b.closed, b.dead, b.latency
	b.mu.Unlock()
	if closed {
		return ErrClosed
	}
	if dead {
		return ErrBotDead
	}
	if lat > 0 {
		t := time.NewTimer(lat)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.floods) > 0 {
		w := b.floods[0]
		b.floods = b.floods[1:]
		return &FloodWaitError{Wait: w}
	}
	if b.failRate > 0 && b.rng.Float64() < b.failRate {
		return ErrInjected
	}
	return nil
}

func (b *MockBot) UploadSegment(ctx context.Context, name string, r io.Reader, size int64, caption func() string) (Segment, error) {
	if err := b.gate(ctx); err != nil {
		return Segment{}, err
	}
	if cut, ok := b.takeCut(); ok {
		io.CopyN(io.Discard, r, min(cut, size))
		return Segment{}, ErrInjected
	}
	data, err := io.ReadAll(io.LimitReader(r, size+1))
	if err != nil {
		return Segment{}, err
	}
	if int64(len(data)) != size {
		return Segment{}, fmt.Errorf("upload %s: reader gave %d bytes, want %d", name, len(data), size)
	}
	var text string
	if caption != nil {
		text = caption()
	}
	b.ch.mu.Lock()
	defer b.ch.mu.Unlock()
	b.ch.next++
	b.ch.segs[b.ch.next] = data
	b.ch.caps[b.ch.next] = text
	b.mu.Lock()
	lost := b.lost > 0
	if lost {
		b.lost--
	}
	b.mu.Unlock()
	if lost {
		return Segment{}, ErrInjected
	}
	return Segment{MsgID: b.ch.next, Size: size}, nil
}

// Caption returns the caption stored with a message, for tests.
func (c *MockChannel) Caption(msgID int) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.caps[msgID]
}

// Messages returns how many segments the channel holds, for tests.
func (c *MockChannel) Messages() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.segs)
}

func (b *MockBot) ReadRange(ctx context.Context, msgID int, off, n int64, w io.Writer) error {
	if err := b.gate(ctx); err != nil {
		return err
	}
	b.ch.mu.Lock()
	data, ok := b.ch.segs[msgID]
	b.ch.mu.Unlock()
	if !ok {
		return fmt.Errorf("message %d: %w", msgID, ErrNotFound)
	}
	if err := checkRange(off, n, int64(len(data)), b.part); err != nil {
		return err
	}
	if cut, ok := b.takeCut(); ok {
		io.Copy(w, bytes.NewReader(data[off:off+min(cut, n)]))
		return ErrInjected
	}
	_, err := io.Copy(w, bytes.NewReader(data[off:off+n]))
	return err
}

func (b *MockBot) DeleteMessages(ctx context.Context, msgIDs []int) error {
	if err := b.gate(ctx); err != nil {
		return err
	}
	b.ch.mu.Lock()
	defer b.ch.mu.Unlock()
	for _, id := range msgIDs {
		delete(b.ch.segs, id)
		delete(b.ch.caps, id)
	}
	return nil
}

func (b *MockBot) Close() error { b.mu.Lock(); b.closed = true; b.mu.Unlock(); return nil }
