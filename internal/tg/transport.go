// Package tg is the only place that talks to Telegram (AGENTS.md rule 5).
// One Transport is one bot bound to one channel; everything above it (pool,
// cache, FUSE) sees only the interface, so tests can use MockBot.
package tg

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"
)

// Segment is a document just stored in the channel. The channel is fixed by
// the Transport, so MsgID plus the config's channel_id is the whole address
// (AGENTS.md rule 4: never file_id).
type Segment struct {
	MsgID int
	Size  int64 // size Telegram reports for the document
}

// Transport is one bot talking to the segment channel. All methods are safe
// for concurrent use.
type Transport interface {
	// UploadSegment streams size bytes from r into a new document. caption (may
	// be nil) is called once, after r is fully read and before the message is
	// sent, so it can include a hash computed while reading.
	UploadSegment(ctx context.Context, name string, r io.Reader, size int64, caption func() string) (Segment, error)

	// ReadRange writes exactly n bytes of the document starting at off to w.
	// off must be a multiple of the part size and n too, unless the range ends
	// exactly at the end of the document; otherwise ErrBadRange. Any bot can
	// read any segment.
	ReadRange(ctx context.Context, msgID int, off, n int64, w io.Writer) error

	// DeleteMessages removes segments. Deleting a missing message is not an error.
	DeleteMessages(ctx context.Context, msgIDs []int) error

	// Close releases the bot's connections. The session file stays on disk.
	Close() error
}

var (
	// ErrBotDead means the bot can no longer be used (revoked token, banned).
	// The pool should stop scheduling work on it.
	ErrBotDead = errors.New("bot is dead")
	// ErrNotFound means the message does not exist or carries no document.
	ErrNotFound = errors.New("segment not found")
	// ErrBadRange means ReadRange got an unaligned or out-of-bounds range.
	ErrBadRange = errors.New("bad range")
	// ErrClosed means the Transport was already closed.
	ErrClosed = errors.New("transport closed")
)

// FloodWaitError is Telegram asking the bot to wait before the next request.
// Match it with errors.As.
type FloodWaitError struct{ Wait time.Duration }

func (e *FloodWaitError) Error() string { return fmt.Sprintf("flood wait %s", e.Wait) }

// checkRange applies the ReadRange alignment rules against the document size.
func checkRange(off, n, size, part int64) error {
	switch {
	case off < 0 || n <= 0 || off+n > size:
		return fmt.Errorf("%w: [%d,+%d) outside document of %d bytes", ErrBadRange, off, n, size)
	case off%part != 0:
		return fmt.Errorf("%w: offset %d not a multiple of %d", ErrBadRange, off, part)
	case n%part != 0 && off+n != size:
		return fmt.Errorf("%w: length %d not a multiple of %d and not ending at EOF", ErrBadRange, n, part)
	}
	return nil
}

type threadsKey struct{}

// WithThreads asks UploadSegment to keep at most n parts in flight (n < 1 is
// ignored). The pool uses it so an upload only takes the slots it was given.
func WithThreads(ctx context.Context, n int) context.Context {
	return context.WithValue(ctx, threadsKey{}, n)
}

// threadsFrom is the part concurrency for one upload: the ctx hint, capped by
// the bot's own maximum.
func threadsFrom(ctx context.Context, max int) int {
	if n, ok := ctx.Value(threadsKey{}).(int); ok && n >= 1 {
		return min(n, max)
	}
	return max
}
