package fsops

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/pnzxr/tgfuse/internal/config"
	"github.com/pnzxr/tgfuse/internal/engine/cache"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/pool"
)

// Purger removes the Telegram messages of deleted files, in batches, at
// background priority.
type Purger struct {
	DB        *meta.DB
	Pool      *pool.Pool
	ChannelID int64 // only messages of this channel can be removed through the pool
	// InUse, if set, reports messages an open file still reads; those wait.
	InUse func(msgID int64) bool
	// OnRemoved, if set, is told which messages were just removed, so cached
	// (and pinned) blocks of those segments can go too.
	OnRemoved func(msgIDs []int64)
	Batch     int // messages per job; default config.DefaultDeleteBatch
}

// Once removes every message that is due and returns how many it removed.
// A failed batch stays queued for the next pass; the first error is returned
// after the other batches were tried.
func (p *Purger) Once(ctx context.Context) (int, error) {
	batch := p.Batch
	if batch < 1 {
		batch = config.DefaultDeleteBatch
	}
	ts, err := p.DB.Tombstones(ctx, 1<<20)
	if err != nil {
		return 0, err
	}
	var due []meta.Tombstone
	for _, t := range ts {
		if t.ChannelID == p.ChannelID && (p.InUse == nil || !p.InUse(t.MessageID)) {
			due = append(due, t)
		}
	}
	var (
		removed int
		errs    []error
	)
	for len(due) > 0 {
		n := min(batch, len(due))
		b := due[:n]
		due = due[n:]
		msgs := make([]int, n)
		rows := make([]int64, n)
		ids := make([]int64, n)
		for i, t := range b {
			msgs[i], rows[i], ids[i] = int(t.MessageID), t.ID, t.MessageID
		}
		// Deleting a message that is already gone is not an error, so a retry
		// after a half-finished batch is safe.
		err := p.Pool.Do(ctx, pool.Job{Class: pool.Background, Run: func(ctx context.Context, sl pool.Slot) error {
			return sl.T.DeleteMessages(ctx, msgs)
		}})
		if err == nil {
			err = p.DB.ClearTombstones(ctx, rows)
		}
		if err != nil {
			if ctx.Err() != nil {
				return removed, ctx.Err()
			}
			errs = append(errs, err)
			continue
		}
		if p.OnRemoved != nil {
			p.OnRemoved(ids)
		}
		removed += n
	}
	return removed, errors.Join(errs...)
}

// Run calls Once now and then every interval until ctx is done. Errors go to
// onErr (may be nil); they are retried on the next pass.
func (p *Purger) Run(ctx context.Context, every time.Duration, onErr func(error)) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if _, err := p.Once(ctx); err != nil && ctx.Err() == nil && onErr != nil {
			onErr(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// LockMount takes the exclusive lock that says "a mount is running on this
// database", next to the database file. The mount holds it for its whole
// life; the kernel drops it if the process dies. Only the mount knows which
// files are open, so while it runs it alone removes Telegram messages.
func LockMount(dbPath string) (unlock func(), err error) {
	f, err := os.OpenFile(filepath.Join(filepath.Dir(dbPath), "mount.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrMounted
		}
		return nil, fmt.Errorf("lock: %w", err)
	}
	return func() { f.Close() }, nil // closing releases the flock
}

// ErrMounted means another process holds the mount lock.
var ErrMounted = errors.New("a tgfuse mount is running on this database")

// SweepCache drops cached and pinned blocks of segments no existing file
// uses, such as those of files deleted while no mount was running. Call it
// once when a mount starts.
func SweepCache(ctx context.Context, db *meta.DB, c *cache.Cache) error {
	live, err := db.LiveMessages(ctx)
	if err != nil {
		return err
	}
	c.DropWhere(func(k cache.Key) bool {
		_, ok := live[meta.MessageRef{ChannelID: k.Chan, MessageID: k.Seg}]
		return !ok
	})
	return nil
}
