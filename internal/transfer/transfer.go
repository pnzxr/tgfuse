// Package transfer implements `tgfuse upload` and `tgfuse download` on top of
// a tg.Transport, the chunker and the meta DB.
package transfer

import (
	"bytes"
	"context"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pnzxr/tgfuse/internal/encrypt"
	"github.com/pnzxr/tgfuse/internal/engine/chunker"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/pool"
	"github.com/pnzxr/tgfuse/internal/tg"
)

// blockParts is how many parts one download ReadRange covers.
const blockParts = 16

// Env is everything a transfer needs.
type Env struct {
	DB        *meta.DB
	P         *pool.Pool // all Telegram work goes through it
	ChannelID int64      // stored with every segment (Bot-API style id)
	SegSize   int64      // segment size for new uploads
	PartSize  int64      // must match the Transports'
	Key       []byte     // encryption key; nil stores new files as they are. Existing encrypted files need it to be read
	Parallel  int        // download blocks submitted to the pool at once (>= 1)
	// Progress, if set, gets (bytes done, total bytes); it may be called from
	// several goroutines and must not block.
	Progress func(done, total int64)
	// Segments, if set, gets (segments finished, total segments) at the start
	// and after each segment is committed, verified or skipped.
	Segments func(done, total int)
}

func (e *Env) segments(done, total int) {
	if e.Segments != nil {
		e.Segments(done, total)
	}
}

func (e *Env) report(done *atomic.Int64, n, total int64) {
	d := done.Add(n)
	if e.Progress != nil {
		e.Progress(d, total)
	}
}

// Caption is the message header: no filename, only what is needed to
// identify and check a segment.
func Caption(uuid string, index int, size int64, sum []byte) string {
	return fmt.Sprintf("tgfuse1 %s %d %d %x", uuid, index, size, sum)
}

func newUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:]), nil
}

func splitRemote(remote string) ([]string, error) {
	p := strings.Trim(path.Clean("/"+remote), "/")
	if p == "" {
		return nil, fmt.Errorf("remote path %q is empty", remote)
	}
	return strings.Split(p, "/"), nil
}

// hashRegion streams f[off, off+n) through SHA-256. A short file hashes as
// whatever is there, which then simply fails the comparison.
func hashRegion(f *os.File, off, n int64) ([]byte, error) {
	h := sha256.New()
	if _, err := io.Copy(h, io.NewSectionReader(f, off, n)); err != nil {
		return nil, err
	}
	return h.Sum(nil), nil
}

// openRegular opens local and returns it with its size.
func openRegular(local string) (*os.File, int64, error) {
	f, err := os.Open(local)
	if err != nil {
		return nil, 0, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, 0, err
	}
	if !st.Mode().IsRegular() {
		f.Close()
		return nil, 0, fmt.Errorf("%s is not a regular file", local)
	}
	return f, st.Size(), nil
}

// Upload stores the local file as remote. Rerunning after an interruption
// skips committed segments; the file only becomes visible when all are
// committed.
func Upload(ctx context.Context, e *Env, local, remote string) error {
	parts, err := splitRemote(remote)
	if err != nil {
		return err
	}
	f, size, err := openRegular(local)
	if err != nil {
		return err
	}
	defer f.Close()

	parent := meta.RootID
	for _, name := range parts[:len(parts)-1] {
		n, err := e.DB.Lookup(ctx, parent, name)
		if errors.Is(err, meta.ErrNotFound) {
			n, err = e.DB.CreateDir(ctx, parent, name)
		}
		if err != nil {
			return err
		}
		if !n.IsDir {
			return fmt.Errorf("%q is a file, not a directory", name)
		}
		parent = n.ID
	}
	return e.uploadFile(ctx, f, size, parent, parts[len(parts)-1])
}

// UploadAt is Upload for a name directly inside the directory parent (the
// mount's staged files), with the same resume and visibility rules.
func UploadAt(ctx context.Context, e *Env, local string, parent int64, name string) error {
	f, size, err := openRegular(local)
	if err != nil {
		return err
	}
	defer f.Close()
	return e.uploadFile(ctx, f, size, parent, name)
}

func (e *Env) uploadFile(ctx context.Context, f *os.File, size, parent int64, name string) error {
	ino, err := e.DB.Pending(ctx, parent, name)
	switch {
	case err == nil && (ino.IsDir || ino.Ready):
		return fmt.Errorf("%s: %w", name, meta.ErrExists)
	case err == nil && (ino.Size != size || ino.SegSize != e.SegSize || e.keyChanged(ino)):
		// A different file, another segment size or another encryption setting:
		// drop the old attempt.
		if err := e.dropPending(ctx, ino.ID); err != nil {
			return err
		}
		ino, err = e.newUpload(ctx, parent, name, size)
	case errors.Is(err, meta.ErrNotFound):
		ino, err = e.newUpload(ctx, parent, name, size)
	}
	if err != nil {
		return err
	}

	segs, err := chunker.Split(size, e.SegSize)
	if err != nil {
		return err
	}
	have, err := e.DB.Segments(ctx, ino.ID)
	if err != nil {
		return err
	}
	for _, s := range segs {
		if s.Index >= len(have) {
			if err := e.DB.AddSegment(ctx, ino.ID, s.Index, s.Length); err != nil {
				return err
			}
		}
	}
	if have, err = e.DB.Segments(ctx, ino.ID); err != nil {
		return err
	}

	// Segments go to the pool side by side (one per bot at a time; the pool
	// decides which bot). Finished ones are counted under a lock so the
	// callback never sees the count go backwards.
	var (
		done     atomic.Int64
		segMu    sync.Mutex
		finished int
	)
	e.segments(0, len(segs))
	segDone := func() {
		segMu.Lock()
		finished++
		e.segments(finished, len(segs))
		segMu.Unlock()
	}
	err = each(ctx, len(segs), max(1, e.P.Alive()), func(ctx context.Context, i int) error {
		s, row := segs[i], have[i]
		if row.State == meta.SegCommitted {
			// The local file must still be what was uploaded.
			sum, err := hashRegion(f, s.Offset, s.Length)
			if err != nil {
				return err
			}
			if !bytes.Equal(sum, row.SHA256) {
				return fmt.Errorf("segment %d: local file changed since it was uploaded; delete the partial upload and start again", s.Index)
			}
			e.report(&done, s.Length, size)
		} else if err := e.uploadSegment(ctx, f, ino, s, &done, size); err != nil {
			return fmt.Errorf("segment %d: %w", s.Index, err)
		}
		segDone()
		return nil
	})
	if err != nil {
		return err
	}
	return e.DB.Finish(ctx, ino.ID)
}

// each runs fn(0..n-1), at most par at a time, starting them in order. The
// first error cancels the context the rest see and is returned.
func each(ctx context.Context, n, par int, fn func(ctx context.Context, i int) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg    sync.WaitGroup
		once  sync.Once
		first error
		sem   = make(chan struct{}, max(1, par))
		cut   bool // stopped before starting everything
	)
	for i := 0; i < n; i++ {
		sem <- struct{}{}
		if ctx.Err() != nil {
			<-sem
			cut = true
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if err := fn(ctx, i); err != nil {
				once.Do(func() { first = err; cancel() })
			}
		}()
	}
	wg.Wait()
	if first != nil {
		return first
	}
	if cut {
		return ctx.Err()
	}
	return nil // everything ran to the end, even if Ctrl-C came just after
}

// keyChanged reports whether a half-finished upload was started with a
// different encryption setting than this run has, so it cannot be continued:
// its stored segments would be a mix.
func (e *Env) keyChanged(ino meta.Inode) bool {
	if ino.Encrypted() != (e.Key != nil) {
		return true
	}
	return e.Key != nil && !bytes.Equal(ino.KeyID, encrypt.KeyID(e.Key))
}

func (e *Env) newUpload(ctx context.Context, parent int64, name string, size int64) (meta.Inode, error) {
	uuid, err := newUUID()
	if err != nil {
		return meta.Inode{}, err
	}
	ino, err := e.DB.CreateUpload(ctx, parent, name, size, e.SegSize, uuid)
	if err != nil || e.Key == nil {
		return ino, err
	}
	// The nonce is stored before any segment is sent, so a resumed upload
	// continues the same keystream.
	nonce, err := encrypt.NewNonce()
	if err == nil {
		err = e.DB.SetEncryption(ctx, ino.ID, nonce, encrypt.KeyID(e.Key))
	}
	if err != nil {
		e.DB.Remove(ctx, ino.ID) // nothing is in Telegram yet
		return meta.Inode{}, err
	}
	ino.EncNonce, ino.KeyID = nonce, encrypt.KeyID(e.Key)
	return ino, nil
}

// dropPending forgets an unfinished upload and deletes its messages. The
// messages are queued as tombstones in the same transaction that removes the
// file, so a failed delete or a crash leaves them to the next mount or `rm`
// instead of orphaning them in the channel. The delete is tried right away
// but its failure is not the upload's: the tombstones stay queued.
func (e *Env) dropPending(ctx context.Context, id int64) error {
	segs, err := e.DB.Segments(ctx, id)
	if err != nil {
		return err
	}
	if _, err := e.DB.Remove(ctx, id); err != nil {
		return err
	}
	mine := map[meta.MessageRef]bool{}
	for _, s := range segs {
		if s.State == meta.SegCommitted {
			mine[meta.MessageRef{ChannelID: s.ChannelID, MessageID: s.MessageID}] = true
		}
	}
	if len(mine) == 0 {
		return nil
	}
	// Only these rows: other tombstones may belong to files a mount still has open.
	queued, err := e.DB.Tombstones(ctx, 1<<20)
	if err != nil {
		return nil
	}
	var ids []int
	var rows []int64
	for _, t := range queued {
		if mine[meta.MessageRef{ChannelID: t.ChannelID, MessageID: t.MessageID}] && t.ChannelID == e.ChannelID {
			ids, rows = append(ids, int(t.MessageID)), append(rows, t.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	err = e.P.Do(ctx, pool.Job{Class: pool.Background, Run: func(ctx context.Context, sl pool.Slot) error {
		return sl.T.DeleteMessages(ctx, ids)
	}})
	if err == nil {
		err = e.DB.ClearTombstones(ctx, rows)
	}
	if err != nil && ctx.Err() != nil {
		return ctx.Err() // cancelled: stop here; the tombstones are safe
	}
	return nil
}

// countReader counts and reports bytes read; it is what makes progress
// smooth inside a 512 MiB segment, and it credits the bot's speed.
type countReader struct {
	r        io.Reader
	e        *Env
	slot     pool.Slot
	done     *atomic.Int64
	total    int64
	reported int64
}

func (c *countReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.reported += int64(n)
	c.e.report(c.done, int64(n), c.total)
	c.slot.Done(int64(n))
	return n, err
}

// uploadSegment sends one segment through the pool and commits it. The job
// may run more than once (another bot after a failure), so everything it
// needs, reader and hash included, is made inside it.
func (e *Env) uploadSegment(ctx context.Context, f *os.File, ino meta.Inode, s chunker.Segment, done *atomic.Int64, total int64) error {
	if err := e.DB.SetSegmentState(ctx, ino.ID, s.Index, meta.SegUploading); err != nil {
		return err
	}
	var (
		seg tg.Segment
		sum []byte
	)
	err := e.P.Do(ctx, pool.Job{Class: pool.Upload, Wide: true, Run: func(ctx context.Context, sl pool.Slot) error {
		h := sha256.New() // of the file's own bytes: what `download` checks
		var src io.Reader = io.TeeReader(io.NewSectionReader(f, s.Offset, s.Length), h)
		var hc hash.Hash // of what is sent, for the caption of an encrypted segment
		if ino.Encrypted() {
			st, err := encrypt.Stream(e.Key, ino.EncNonce, s.Offset)
			if err != nil {
				return pool.Permanent(err)
			}
			hc = sha256.New()
			src = io.TeeReader(cipher.StreamReader{S: st, R: src}, hc)
		}
		cr := &countReader{r: src, e: e, slot: sl, done: done, total: total}
		sum = nil
		caption := func() string { // runs after the reader hit EOF
			sum = h.Sum(nil)
			// The caption is readable in Telegram: for an encrypted file it
			// must not carry a fingerprint of the plain bytes.
			if hc != nil {
				return Caption(ino.UUID, s.Index, s.Length, hc.Sum(nil))
			}
			return Caption(ino.UUID, s.Index, s.Length, sum)
		}
		var err error
		seg, err = sl.T.UploadSegment(ctx, fmt.Sprintf("%s-%d.bin", ino.UUID, s.Index), cr, s.Length, caption)
		if err != nil {
			done.Add(-cr.reported) // the segment will be redone, not counted twice
			return err
		}
		if cr.reported != s.Length || sum == nil {
			return pool.Permanent(discard(ctx, sl.T, seg, fmt.Errorf("read %d of %d bytes", cr.reported, s.Length)))
		}
		if seg.Size != s.Length {
			return pool.Permanent(discard(ctx, sl.T, seg, fmt.Errorf("Telegram stores %d bytes, sent %d", seg.Size, s.Length)))
		}
		// Verify the message exists and its last part is readable.
		last := (s.Length - 1) / e.PartSize * e.PartSize
		if err := sl.T.ReadRange(ctx, seg.MsgID, last, s.Length-last, io.Discard); err != nil {
			return discard(ctx, sl.T, seg, fmt.Errorf("verify message %d: %w", seg.MsgID, err))
		}
		return nil
	}})
	if err != nil {
		return err
	}
	if err := e.DB.CommitSegment(ctx, ino.ID, s.Index, e.ChannelID, int64(seg.MsgID), sum); err != nil {
		// The message is verified but no row points at it, and the next run
		// uploads the segment again: do not leave this copy behind.
		return e.deleteUncommitted(ctx, seg, err)
	}
	return nil
}

// deleteUncommitted removes a message the database does not know about,
// even if ctx is already cancelled (the usual reason the commit failed), but
// not for longer than a dead network allows.
func (e *Env) deleteUncommitted(ctx context.Context, seg tg.Segment, cause error) error {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deleteTimeout)
	defer cancel()
	err := e.P.Do(dctx, pool.Job{Class: pool.Background, Run: func(ctx context.Context, sl pool.Slot) error {
		return sl.T.DeleteMessages(ctx, []int{seg.MsgID})
	}})
	if err != nil {
		return errors.Join(cause, fmt.Errorf("message %d is in the channel but not in the database; delete it by hand: %w", seg.MsgID, err))
	}
	return cause
}

// deleteTimeout bounds cleanup deletes that must outlive a cancelled context.
var deleteTimeout = 30 * time.Second

// discard deletes a segment that failed verification (best effort).
func discard(ctx context.Context, t tg.Transport, seg tg.Segment, cause error) error {
	// Runs even when ctx is cancelled (the cleanup must happen after Ctrl-C),
	// so it needs a deadline of its own.
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deleteTimeout)
	defer cancel()
	if err := t.DeleteMessages(dctx, []int{seg.MsgID}); err != nil {
		cause = errors.Join(cause, fmt.Errorf("deleting message %d: %w", seg.MsgID, err))
	}
	return cause
}

// Download writes the remote file to local. It never replaces an existing
// file, and the data is written to local+".part", which only becomes local
// once every segment has been verified, so an interrupted download cannot be
// mistaken for a finished one. A .part file left by an earlier
// download of the same file (named by the .part.id next to it) is resumed:
// segments already on it with the right SHA-256 are skipped. Any other file
// at that name is refused, never overwritten.
func Download(ctx context.Context, e *Env, remote, local string) error {
	parts, err := splitRemote(remote)
	if err != nil {
		return err
	}
	ino := meta.Inode{ID: meta.RootID, IsDir: true}
	for _, name := range parts {
		if !ino.IsDir {
			return fmt.Errorf("%s: %w", remote, meta.ErrNotDir)
		}
		if ino, err = e.DB.Lookup(ctx, ino.ID, name); err != nil {
			return fmt.Errorf("%s: %w", remote, err)
		}
	}
	if ino.IsDir {
		return fmt.Errorf("%s is a directory", remote)
	}
	want, err := chunker.Split(ino.Size, ino.SegSize)
	if err != nil {
		return err
	}
	rows, err := e.DB.Segments(ctx, ino.ID)
	if err != nil {
		return err
	}
	if len(rows) != len(want) {
		return fmt.Errorf("%s: database has %d segments, expected %d", remote, len(rows), len(want))
	}
	for i, r := range rows {
		if r.State != meta.SegCommitted || r.Size != want[i].Length || len(r.SHA256) != 32 {
			return fmt.Errorf("%s: segment %d is not a committed %d-byte segment", remote, i, want[i].Length)
		}
		if r.ChannelID != e.ChannelID {
			return fmt.Errorf("%s: segment %d is stored in channel %d, but channel_id is %d", remote, i, r.ChannelID, e.ChannelID)
		}
	}

	if ino.Encrypted() {
		switch {
		case e.Key == nil:
			return fmt.Errorf("%s: %w", remote, encrypt.ErrNoKey)
		case !bytes.Equal(ino.KeyID, encrypt.KeyID(e.Key)):
			return fmt.Errorf("%s: %w", remote, encrypt.ErrWrongKey)
		}
	}
	if _, err := os.Lstat(local); err == nil {
		return fmt.Errorf("%s already exists; remove it or pick another name", local)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	partial := local + ".part"
	out, err := openPartial(partial, partMarker(ino))
	if err != nil {
		return err
	}
	defer out.Close()
	if err := out.Truncate(ino.Size); err != nil { // sparse; also cuts a longer stale tail
		return err
	}

	var done atomic.Int64
	e.segments(0, len(want))
	for i, s := range want {
		sum, err := hashRegion(out, s.Offset, s.Length)
		if err != nil {
			return err
		}
		if bytes.Equal(sum, rows[i].SHA256) {
			e.report(&done, s.Length, ino.Size)
			e.segments(i+1, len(want))
			continue
		}
		if err := e.fetchSegment(ctx, out, ino, s, rows[i], &done, ino.Size); err != nil {
			return fmt.Errorf("segment %d: %w", i, err)
		}
		if sum, err = hashRegion(out, s.Offset, s.Length); err != nil {
			return err
		}
		if !bytes.Equal(sum, rows[i].SHA256) {
			return fmt.Errorf("segment %d: sha256 mismatch after download", i)
		}
		e.segments(i+1, len(want))
	}
	if err := out.Sync(); err != nil {
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	if err := os.Rename(partial, local); err != nil {
		return err
	}
	os.Remove(partial + ".id")
	return nil
}

// partMarker says which stored file a .part file is a download of.
func partMarker(ino meta.Inode) string { return fmt.Sprintf("%d:%s", ino.ID, ino.UUID) }

// openPartial opens the file the download writes into. A .part file is only
// resumed (and truncated) if the sidecar next to it names this very file;
// anything else at that name is somebody's file and is left alone.
func openPartial(partial, marker string) (*os.File, error) {
	side := partial + ".id"
	if b, err := os.ReadFile(side); err == nil && string(b) == marker {
		return os.OpenFile(partial, os.O_RDWR|os.O_CREATE, 0o644)
	}
	if _, err := os.Lstat(partial); err == nil {
		return nil, fmt.Errorf("%s already exists and is not an unfinished download of this file; move it away", partial)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err := os.WriteFile(side, []byte(marker), 0o600); err != nil {
		return nil, err
	}
	return os.OpenFile(partial, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
}

// fetchSegment pwrites one segment into out, one pool job per block, Parallel
// blocks submitted at a time. Any bot may take any block; a retried block just
// rewrites the same bytes at the same offset.
func (e *Env) fetchSegment(ctx context.Context, out *os.File, ino meta.Inode, s chunker.Segment, row meta.Segment, done *atomic.Int64, total int64) error {
	block := blockParts * e.PartSize
	blocks := int((s.Length + block - 1) / block)
	return each(ctx, blocks, e.Parallel, func(ctx context.Context, i int) error {
		off := int64(i) * block
		n := min(block, s.Length-off)
		return e.P.Do(ctx, pool.Job{Class: pool.Background, Run: func(ctx context.Context, sl pool.Slot) error {
			var dst io.Writer = io.NewOffsetWriter(out, s.Offset+off)
			if ino.Encrypted() { // decrypt as the bytes arrive; a retry starts a fresh keystream
				st, err := encrypt.Stream(e.Key, ino.EncNonce, s.Offset+off)
				if err != nil {
					return pool.Permanent(err)
				}
				dst = cipher.StreamWriter{S: st, W: dst}
			}
			w := &progressWriter{w: dst, e: e, slot: sl, done: done, total: total}
			err := sl.T.ReadRange(ctx, int(row.MessageID), off, n, w)
			if err != nil {
				done.Add(-w.n)
			}
			return err
		}})
	})
}

type progressWriter struct {
	w     io.Writer
	e     *Env
	slot  pool.Slot
	done  *atomic.Int64
	total int64
	n     int64
}

func (p *progressWriter) Write(b []byte) (int, error) {
	n, err := p.w.Write(b)
	p.n += int64(n)
	p.e.report(p.done, int64(n), p.total)
	p.slot.Done(int64(n))
	return n, err
}
