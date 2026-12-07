package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pnzxr/tgfuse/internal/encrypt"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/pool"
	"github.com/pnzxr/tgfuse/internal/tg"
)

const (
	part    = 1024
	segSize = 5000 // not a multiple of part: segments end mid-part
)

var errBoom = errors.New("boom")

// flaky fails the Nth UploadSegment (after eating half the stream) or the
// Nth ReadRange, and counts calls. Its failure is permanent, so the pool
// hands it to the caller instead of retrying; transient failures have their
// own test.
type flaky struct {
	tg.Transport
	mu                   sync.Mutex
	uploads, reads       int
	failUpload, failRead int
}

func (f *flaky) UploadSegment(ctx context.Context, name string, r io.Reader, size int64, c func() string) (tg.Segment, error) {
	f.mu.Lock()
	f.uploads++
	fail := f.uploads == f.failUpload
	f.mu.Unlock()
	if fail {
		io.CopyN(io.Discard, r, size/2)
		return tg.Segment{}, pool.Permanent(errBoom)
	}
	return f.Transport.UploadSegment(ctx, name, r, size, c)
}

func (f *flaky) ReadRange(ctx context.Context, id int, off, n int64, w io.Writer) error {
	f.mu.Lock()
	f.reads++
	fail := f.reads == f.failRead
	f.mu.Unlock()
	if fail {
		return pool.Permanent(errBoom)
	}
	return f.Transport.ReadRange(ctx, id, off, n, w)
}

type rig struct {
	t   *testing.T
	ch  *tg.MockChannel
	db  *meta.DB
	dir string
}

func newRig(t *testing.T) *rig {
	t.Helper()
	db, err := meta.Open(context.Background(), filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return &rig{t: t, ch: tg.NewMockChannel(), db: db, dir: t.TempDir()}
}

// env builds an Env whose pool has one bot per transport.
func (r *rig) env(ts ...tg.Transport) *Env {
	p, err := pool.New(ts, pool.Options{BackoffBase: time.Millisecond})
	if err != nil {
		panic(err)
	}
	r.t.Cleanup(p.Close)
	return &Env{DB: r.db, P: p, ChannelID: -1001234, SegSize: segSize, PartSize: part, Parallel: 3}
}

func (r *rig) bot() *tg.MockBot { return r.ch.NewBot(part) }

func (r *rig) file(t *testing.T, name string, size int) string {
	t.Helper()
	data := make([]byte, size)
	rng := rand.New(rand.NewPCG(uint64(size), 7))
	for i := range data {
		data[i] = byte(rng.UintN(256))
	}
	p := filepath.Join(r.dir, name)
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func sum(t *testing.T, p string) [32]byte {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return sha256.Sum256(b)
}

func visible(r *rig, name string) bool {
	_, err := r.db.Lookup(context.Background(), meta.RootID, name)
	return err == nil
}

var bg = context.Background()

func TestRoundTrip(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 3*segSize+777) // 4 segments, short last
	e := r.env(r.bot())
	if err := Upload(bg, e, src, "movies/2024/a.mkv"); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, e, "/movies/2024/a.mkv", dst); err != nil {
		t.Fatal(err)
	}
	if sum(t, src) != sum(t, dst) {
		t.Fatal("hash differs")
	}

	// Rows hold channel+message ids and the hash; captions carry the header, no filename.
	m := must(t, r.db, "movies")
	y := must(t, r.db, "2024", m.ID)
	f, _ := r.db.Lookup(bg, y.ID, "a.mkv")
	segs, _ := r.db.Segments(bg, f.ID)
	if len(segs) != 4 {
		t.Fatalf("%d segments", len(segs))
	}
	for i, s := range segs {
		if s.ChannelID != -1001234 || s.MessageID == 0 || len(s.SHA256) != 32 || s.State != meta.SegCommitted {
			t.Fatalf("segment %d: %+v", i, s)
		}
		c := r.ch.Caption(int(s.MessageID))
		if c != Caption(f.UUID, i, s.Size, s.SHA256) || strings.Contains(c, "a.mkv") {
			t.Fatalf("caption %q", c)
		}
	}

	if err := Upload(bg, e, src, "movies/2024/a.mkv"); !errors.Is(err, meta.ErrExists) {
		t.Fatalf("overwrite: %v", err)
	}
}

func must(t *testing.T, db *meta.DB, name string, parent ...int64) meta.Inode {
	t.Helper()
	p := meta.RootID
	if len(parent) > 0 {
		p = parent[0]
	}
	n, err := db.Lookup(bg, p, name)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestEmptyFile(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 0)
	e := r.env(r.bot())
	if err := Upload(bg, e, src, "empty"); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, e, "empty", dst); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(dst); err != nil || st.Size() != 0 {
		t.Fatalf("%v %v", st, err)
	}
}

func TestUploadResume(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 4*segSize+10) // 5 segments
	f := &flaky{Transport: r.bot(), failUpload: 3}
	if err := Upload(bg, r.env(f), src, "a"); !errors.Is(err, errBoom) {
		t.Fatalf("got %v", err)
	}
	if visible(r, "a") {
		t.Fatal("incomplete file is visible")
	}
	if r.ch.Messages() != 2 {
		t.Fatalf("%d messages after failure, want 2", r.ch.Messages())
	}

	f2 := &flaky{Transport: r.bot()}
	if err := Upload(bg, r.env(f2), src, "a"); err != nil {
		t.Fatal(err)
	}
	if f2.uploads != 3 {
		t.Fatalf("resume uploaded %d segments, want 3", f2.uploads)
	}
	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, r.env(r.bot()), "a", dst); err != nil {
		t.Fatal(err)
	}
	if sum(t, src) != sum(t, dst) {
		t.Fatal("hash differs")
	}
}

func TestUploadCancelThenResume(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 3*segSize)
	ctx, cancel := context.WithCancel(bg)
	e := r.env(r.bot())
	e.Progress = func(done, _ int64) {
		if done >= segSize+100 { // inside the second segment
			cancel()
		}
	}
	if err := Upload(ctx, e, src, "a"); err == nil {
		t.Fatal("expected cancellation")
	}
	if visible(r, "a") {
		t.Fatal("incomplete file is visible")
	}
	if err := Upload(bg, r.env(r.bot()), src, "a"); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, r.env(r.bot()), "a", dst); err != nil || sum(t, src) != sum(t, dst) {
		t.Fatalf("download: %v", err)
	}
}

func TestUploadResumeDetectsChangedFile(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 3*segSize)
	f := &flaky{Transport: r.bot(), failUpload: 2}
	Upload(bg, r.env(f), src, "a")
	b, _ := os.ReadFile(src)
	b[10] ^= 0xff // same size, different content
	os.WriteFile(src, b, 0o644)
	if err := Upload(bg, r.env(r.bot()), src, "a"); err == nil || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("got %v", err)
	}
	if visible(r, "a") {
		t.Fatal("visible")
	}
}

func TestUploadDropsStalePartialOfOtherSize(t *testing.T) {
	r := newRig(t)
	f := &flaky{Transport: r.bot(), failUpload: 2}
	Upload(bg, r.env(f), r.file(t, "old", 3*segSize), "a")
	if r.ch.Messages() != 1 {
		t.Fatalf("%d messages", r.ch.Messages())
	}
	src := r.file(t, "new", 2*segSize+5)
	if err := Upload(bg, r.env(r.bot()), src, "a"); err != nil {
		t.Fatal(err)
	}
	if r.ch.Messages() != 3 { // the stale message was deleted; 3 new ones
		t.Fatalf("%d messages", r.ch.Messages())
	}
}

func TestDownloadResume(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 4*segSize+3)
	if err := Upload(bg, r.env(r.bot()), src, "a"); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(r.dir, "dst")

	e := r.env(&flaky{Transport: r.bot(), failRead: 3}) // one block per segment: dies on segment 2, after 0 and 1 are on disk
	e.Parallel = 1
	if err := Download(bg, e, "a", dst); !errors.Is(err, errBoom) {
		t.Fatalf("got %v", err)
	}
	// The unfinished download is not at the name the finished file will have.
	if _, err := os.Stat(dst); err == nil {
		t.Fatal("an unfinished download sits at the final name; it looks complete")
	}
	if _, err := os.Stat(dst + ".part"); err != nil {
		t.Fatalf("no partial output to resume from: %v", err)
	}

	f2 := &flaky{Transport: r.bot()}
	if err := Download(bg, r.env(f2), "a", dst); err != nil {
		t.Fatal(err)
	}
	if f2.reads != 3 { // segments 0 and 1 verified on disk and skipped; 2, 3, 4 left
		t.Fatalf("resume did %d reads", f2.reads)
	}
	if sum(t, src) != sum(t, dst) {
		t.Fatal("hash differs")
	}
	if _, err := os.Stat(dst + ".part"); err == nil {
		t.Fatal("the partial file is still there after the rename")
	}
}

func TestDownloadRefusesToReplaceAnExistingFile(t *testing.T) {
	r := newRig(t)
	if err := Upload(bg, r.env(r.bot()), r.file(t, "src", segSize), "a"); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(r.dir, "precious")
	os.WriteFile(dst, []byte("do not touch"), 0o644)
	if err := Download(bg, r.env(r.bot()), "a", dst); err == nil || !strings.Contains(err.Error(), "exists") {
		t.Fatalf("got %v", err)
	}
	if b, _ := os.ReadFile(dst); string(b) != "do not touch" {
		t.Fatalf("the existing file was overwritten: %q", b)
	}
	if _, err := os.Stat(dst + ".part"); err == nil {
		t.Fatal("a partial file was created before the check")
	}
}

func TestDownloadRepairsCorruptOutputAndRejectsCorruptSegment(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 2*segSize)
	e := r.env(r.bot())
	if err := Upload(bg, e, src, "a"); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(r.dir, "dst")
	b, _ := os.ReadFile(src)
	b[segSize+1] ^= 1                                              // corrupt segment 1 on disk
	os.WriteFile(dst+".part", append(b, "tail garbage"...), 0o644) // a damaged unfinished download
	os.WriteFile(dst+".part.id", []byte(partMarker(must(t, r.db, "a"))), 0o600)
	if err := Download(bg, e, "a", dst); err != nil || sum(t, src) != sum(t, dst) {
		t.Fatalf("repair: %v", err)
	}

	// Telegram serving other bytes than were hashed must fail, not pass silently.
	os.Remove(dst)
	n := must(t, r.db, "a")
	segs, _ := r.db.Segments(bg, n.ID)
	bad := bytes.Repeat([]byte{1}, segSize)
	other, err := r.bot().UploadSegment(bg, "x", bytes.NewReader(bad), segSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.db.CommitSegment(bg, n.ID, 0, segs[0].ChannelID, int64(other.MsgID), segs[0].SHA256)
	if err := Download(bg, e, "a", dst); err == nil || !strings.Contains(err.Error(), "sha256") {
		t.Fatalf("got %v", err)
	}
}

func TestDownloadErrors(t *testing.T) {
	r := newRig(t)
	e := r.env(r.bot())
	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, e, "nope", dst); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("got %v", err)
	}
	f := &flaky{Transport: r.bot(), failUpload: 1}
	Upload(bg, r.env(f), r.file(t, "src", 100), "half")
	if err := Download(bg, e, "half", dst); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("incomplete upload downloadable: %v", err)
	}
}

func TestRoundTripMultiBlockSegments(t *testing.T) { // segments span several parallel blocks
	r := newRig(t)
	src := r.file(t, "src", 100_000)
	e := r.env(r.bot())
	e.SegSize = 40_000 // 3 blocks of 16 KiB per segment
	if err := Upload(bg, e, src, "a"); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, e, "a", dst); err != nil || sum(t, src) != sum(t, dst) {
		t.Fatalf("download: %v", err)
	}
}

// counting wraps a bot and counts its uploads and reads.
type counting struct {
	tg.Transport
	uploads, reads atomic.Int32
}

func (c *counting) UploadSegment(ctx context.Context, name string, r io.Reader, size int64, cap func() string) (tg.Segment, error) {
	c.uploads.Add(1)
	return c.Transport.UploadSegment(ctx, name, r, size, cap)
}

func (c *counting) ReadRange(ctx context.Context, id int, off, n int64, w io.Writer) error {
	c.reads.Add(1)
	return c.Transport.ReadRange(ctx, id, off, n, w)
}

// meeting holds every upload until all n bots have one in flight, so the
// test sees the pool really spreading segments instead of hoping that a
// millisecond of latency makes them overlap.
type meeting struct {
	tg.Transport
	arrived *atomic.Int32
	n       int32
	all     chan struct{}
}

func (m meeting) UploadSegment(ctx context.Context, name string, r io.Reader, size int64, c func() string) (tg.Segment, error) {
	if m.arrived.Add(1) == m.n {
		close(m.all)
	}
	select {
	case <-m.all:
	case <-time.After(5 * time.Second): // the pool did not use every bot at once
	}
	return m.Transport.UploadSegment(ctx, name, r, size, c)
}

func TestSegmentsSpreadOverBotsAndAnyBotDownloads(t *testing.T) {
	r := newRig(t)
	bots := make([]*counting, 4)
	ts := make([]tg.Transport, 4)
	var arrived atomic.Int32
	all := make(chan struct{})
	for i := range bots {
		bots[i] = &counting{Transport: r.bot()}
		ts[i] = meeting{bots[i], &arrived, int32(len(bots)), all}
	}
	src := r.file(t, "src", 8*segSize+5) // 9 segments
	e := r.env(ts...)
	var progressMax atomic.Int64
	var lastSeg atomic.Int32
	e.Progress = func(done, _ int64) { progressMax.Store(max(progressMax.Load(), done)) }
	e.Segments = func(done, _ int) {
		if int32(done) < lastSeg.Load() {
			t.Errorf("segment count went back to %d", done)
		}
		lastSeg.Store(int32(done))
	}
	if err := Upload(bg, e, src, "a"); err != nil {
		t.Fatal(err)
	}
	used := 0
	for _, b := range bots {
		if b.uploads.Load() > 0 {
			used++
		}
	}
	if used != 4 || lastSeg.Load() != 9 {
		t.Fatalf("%d of 4 bots uploaded, %d segments counted", used, lastSeg.Load())
	}
	if r.ch.Messages() != 9 {
		t.Fatalf("%d messages", r.ch.Messages())
	}

	// A different set of bots (fresh sessions) reads everything back.
	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, r.env(r.bot(), r.bot()), "a", dst); err != nil || sum(t, src) != sum(t, dst) {
		t.Fatalf("download: %v", err)
	}
}

func TestTransientErrorsAreRetried(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 3*segSize+1)
	// A plain error (not Permanent): the pool retries and the file still arrives intact.
	failing := &transient{Transport: r.bot(), failUploads: map[int32]bool{2: true}, failReads: map[int32]bool{1: true, 4: true}}
	e := r.env(failing)
	if err := Upload(bg, e, src, "a"); err != nil {
		t.Fatal(err)
	}
	if r.ch.Messages() != 4 { // the failed attempt stored nothing
		t.Fatalf("%d messages", r.ch.Messages())
	}
	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, e, "a", dst); err != nil || sum(t, src) != sum(t, dst) {
		t.Fatalf("download: %v", err)
	}
}

type transient struct {
	tg.Transport
	up, rd                 atomic.Int32
	failUploads, failReads map[int32]bool
}

func (f *transient) UploadSegment(ctx context.Context, name string, r io.Reader, size int64, c func() string) (tg.Segment, error) {
	if f.failUploads[f.up.Add(1)] {
		io.CopyN(io.Discard, r, size/2)
		return tg.Segment{}, errBoom
	}
	return f.Transport.UploadSegment(ctx, name, r, size, c)
}

func (f *transient) ReadRange(ctx context.Context, id int, off, n int64, w io.Writer) error {
	if f.failReads[f.rd.Add(1)] {
		w.Write(make([]byte, n/2)) // half a block of junk lands first; the retry overwrites it
		return errBoom
	}
	return f.Transport.ReadRange(ctx, id, off, n, w)
}

func TestBotDiesDuringTransfer(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 6*segSize)
	dying := &dyingBot{Transport: r.bot(), after: 1, died: make(chan struct{})} // serves one upload, then every call fails
	// The good bot holds its first upload until the dying one has been tried
	// again and failed, so the pool certainly runs into the dead bot.
	good := waitsFor{r.bot(), dying.died}
	e := r.env(dying, good)
	if err := Upload(bg, e, src, "a"); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, e, "a", dst); err != nil || sum(t, src) != sum(t, dst) {
		t.Fatalf("download: %v", err)
	}
	if st := e.P.Stats(); st[0].State != pool.Dead || st[1].State != pool.Healthy {
		t.Fatalf("%+v", st)
	}
}

type dyingBot struct {
	tg.Transport
	after int32
	calls atomic.Int32
	died  chan struct{} // closed when it first answers ErrBotDead
	once  sync.Once
}

func (d *dyingBot) dead() bool {
	if d.calls.Add(1) <= d.after+1 { // +1: the verify read of the first upload
		return false
	}
	d.once.Do(func() { close(d.died) })
	return true
}

// waitsFor holds every upload until ch is closed.
type waitsFor struct {
	tg.Transport
	ch <-chan struct{}
}

func (w waitsFor) UploadSegment(ctx context.Context, name string, r io.Reader, size int64, c func() string) (tg.Segment, error) {
	select {
	case <-w.ch:
	case <-time.After(5 * time.Second):
	}
	return w.Transport.UploadSegment(ctx, name, r, size, c)
}

func (d *dyingBot) UploadSegment(ctx context.Context, name string, rd io.Reader, size int64, c func() string) (tg.Segment, error) {
	if d.dead() {
		io.CopyN(io.Discard, rd, size/3)
		return tg.Segment{}, tg.ErrBotDead
	}
	return d.Transport.UploadSegment(ctx, name, rd, size, c)
}

func (d *dyingBot) ReadRange(ctx context.Context, id int, off, n int64, w io.Writer) error {
	if d.dead() {
		return tg.ErrBotDead
	}
	return d.Transport.ReadRange(ctx, id, off, n, w)
}

func TestDownloadRejectsOtherChannel(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 2*segSize)
	e := r.env(r.bot())
	if err := Upload(bg, e, src, "a"); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(r.dir, "dst")
	e.ChannelID = -999 // the config now points at another channel
	if err := Download(bg, e, "a", dst); err == nil {
		t.Fatal("downloaded segments stored in another channel")
	}
	if _, err := os.Stat(dst); err == nil {
		t.Fatal("output created before the channel was checked")
	}
}

// noDelete is a bot whose message deletes always fail.
type noDelete struct{ tg.Transport }

func (noDelete) DeleteMessages(context.Context, []int) error { return pool.Permanent(errBoom) }

// Dropping a stale partial upload must not forget its messages before they
// are gone from Telegram: if the delete fails (or the process dies), they
// stay queued as tombstones for the next mount or `rm` instead of being
// orphaned in the channel for good.
func TestDroppedPartialKeepsItsMessagesQueuedWhenDeleteFails(t *testing.T) {
	r := newRig(t)
	f := &flaky{Transport: r.bot(), failUpload: 2}
	Upload(bg, r.env(f), r.file(t, "old", 3*segSize), "a") // leaves 1 committed segment
	old, err := r.db.Pending(bg, meta.RootID, "a")
	if err != nil {
		t.Fatal(err)
	}
	oldSegs, _ := r.db.Segments(bg, old.ID)
	if oldSegs[0].State != meta.SegCommitted {
		t.Fatalf("setup: first segment is %s", oldSegs[0].State)
	}

	src := r.file(t, "new", 2*segSize+5) // other size: the partial is dropped
	if err := Upload(bg, r.env(noDelete{r.bot()}), src, "a"); err != nil {
		t.Fatalf("a failed cleanup must not fail the upload: %v", err)
	}
	ts, err := r.db.Tombstones(bg, 100)
	if err != nil || len(ts) != 1 || ts[0].MessageID != oldSegs[0].MessageID || ts[0].ChannelID != oldSegs[0].ChannelID {
		t.Fatalf("stale message not queued for deletion: %+v, %v", ts, err)
	}
}

// When the delete works the messages go at once and nothing stays queued.
func TestDroppedPartialLeavesNoTombstoneWhenDeleteWorks(t *testing.T) {
	r := newRig(t)
	f := &flaky{Transport: r.bot(), failUpload: 2}
	Upload(bg, r.env(f), r.file(t, "old", 3*segSize), "a")
	if err := Upload(bg, r.env(r.bot()), r.file(t, "new", 2*segSize+5), "a"); err != nil {
		t.Fatal(err)
	}
	if ts, _ := r.db.Tombstones(bg, 100); len(ts) != 0 {
		t.Fatalf("tombstones left: %+v", ts)
	}
	if r.ch.Messages() != 3 {
		t.Fatalf("%d messages, want 3", r.ch.Messages())
	}
}

// dbDown takes the database away while the upload is verifying the message,
// so the commit that follows fails.
type dbDown struct {
	tg.Transport
	db *meta.DB
}

func (d dbDown) ReadRange(ctx context.Context, id int, off, n int64, w io.Writer) error {
	d.db.Close()
	return d.Transport.ReadRange(ctx, id, off, n, w)
}

// A segment that is on Telegram but could not be committed has no row that
// points at it, and the next run uploads it again: the first message must
// not be left behind.
func TestSegmentThatCannotBeCommittedIsDeletedFromTelegram(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", segSize)
	err := Upload(bg, r.env(dbDown{r.bot(), r.db}), src, "a")
	if err == nil {
		t.Fatal("upload succeeded without a database")
	}
	if n := r.ch.Messages(); n != 0 {
		t.Fatalf("%d message(s) left in the channel with no row pointing at them (err: %v)", n, err)
	}
}

// shortStored reports one byte less than was sent, so the upload discards the
// message; its delete then never returns on its own, like a dead network.
type shortStored struct{ tg.Transport }

func (s shortStored) UploadSegment(ctx context.Context, name string, r io.Reader, size int64, c func() string) (tg.Segment, error) {
	seg, err := s.Transport.UploadSegment(ctx, name, r, size, c)
	seg.Size--
	return seg, err
}

func (shortStored) DeleteMessages(ctx context.Context, _ []int) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(8 * time.Second): // safety net so a failing test ends
		return errBoom
	}
}

// Cleanup deletes outlive a cancelled context (they must run after Ctrl-C),
// so they need a deadline of their own or a dead network hangs the shutdown.
func TestDiscardIsBoundedByATimeout(t *testing.T) {
	old := deleteTimeout
	deleteTimeout = 100 * time.Millisecond
	t.Cleanup(func() { deleteTimeout = old })

	r := newRig(t)
	src := r.file(t, "src", segSize)
	done := make(chan error, 1)
	go func() { done <- Upload(bg, r.env(shortStored{r.bot()}), src, "a") }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("upload of a mis-sized segment succeeded")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the cleanup delete has no deadline: the upload is hanging")
	}
}

// The mock used to fail only at the start of a call. Real connections break
// halfway: the writer already holds a partial answer, the reader is partly
// consumed. The pool then retries the same job, which must start over
// cleanly and keep the progress count right.
func TestDownloadSurvivesAnswersCutMidStream(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 3*segSize+11)
	if err := Upload(bg, r.env(r.bot()), src, "a"); err != nil {
		t.Fatal(err)
	}
	b := r.bot()
	b.FailAfterBytes(part/2+3, 4) // four answers stop halfway through a part
	e := r.env(b)
	var most atomic.Int64
	e.Progress = func(done, _ int64) { most.Store(max(most.Load(), done)) }
	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, e, "a", dst); err != nil || sum(t, src) != sum(t, dst) {
		t.Fatalf("download: %v", err)
	}
	if most.Load() > 3*segSize+11 {
		t.Fatalf("progress reached %d of %d: cut answers were counted twice", most.Load(), 3*segSize+11)
	}
}

func TestUploadSurvivesAStreamCutMidSegment(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 2*segSize+5)
	b := r.bot()
	b.FailAfterBytes(segSize/2, 3) // three uploads die with half the segment read
	e := r.env(b)
	var most atomic.Int64
	e.Progress = func(done, _ int64) { most.Store(max(most.Load(), done)) }
	if err := Upload(bg, e, src, "a"); err != nil {
		t.Fatal(err)
	}
	if most.Load() > 2*segSize+5 {
		t.Fatalf("progress reached %d of %d", most.Load(), 2*segSize+5)
	}
	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, r.env(r.bot()), "a", dst); err != nil || sum(t, src) != sum(t, dst) {
		t.Fatalf("download: %v", err)
	}
}

// A send that went through but answered with an error: the upload is retried
// and must end with an intact file that points at the retry's message.
func TestUploadSurvivesASendWhoseAnswerWasLost(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", segSize)
	b := r.bot()
	b.FailAfterSend(1)
	if err := Upload(bg, r.env(b), src, "a"); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, r.env(r.bot()), "a", dst); err != nil || sum(t, src) != sum(t, dst) {
		t.Fatalf("download: %v", err)
	}
	if n := r.ch.Messages(); n != 1 {
		// The first message exists but nothing knows its id: it cannot be
		// deleted without a Transport that can look messages up (review #5).
		t.Logf("known gap: %d messages in the channel for one segment", n)
	}
}

// Everything ran; a cancel that comes after the last job is not a failure.
func TestEachIgnoresCancelAfterTheLastJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	err := each(ctx, 3, 3, func(context.Context, int) error { return nil })
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	cancel()
	if err := each(ctx, 3, 1, func(context.Context, int) error { return nil }); err == nil {
		t.Fatal("work that never started was reported as done")
	}
}

// A .part file that is not ours must survive a download of the same name.
func TestDownloadLeavesAForeignPartFileAlone(t *testing.T) {
	r := newRig(t)
	if err := Upload(bg, r.env(r.bot()), r.file(t, "src", segSize), "a"); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(r.dir, "dst")
	os.WriteFile(dst+".part", []byte("somebody else's data"), 0o644)
	if err := Download(bg, r.env(r.bot()), "a", dst); err == nil || !strings.Contains(err.Error(), "not an unfinished download") {
		t.Fatalf("got %v", err)
	}
	if b, _ := os.ReadFile(dst + ".part"); string(b) != "somebody else's data" {
		t.Fatalf("the foreign file was changed: %q", b)
	}
	if _, err := os.Stat(dst); err == nil {
		t.Fatal("a download appeared anyway")
	}
}

func testKey(b byte) []byte { return bytes.Repeat([]byte{b}, encrypt.KeyLen) }

// Encrypted files: Telegram holds bytes that are not the file, the caption does
// not fingerprint the file, and only the right key gets the file back.
func TestEncryptedRoundTrip(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 3*segSize+777) // 4 segments, short last
	plain, _ := os.ReadFile(src)
	e := r.env(r.bot())
	e.Key = testKey(1)
	if err := Upload(bg, e, src, "secret.mkv"); err != nil {
		t.Fatal(err)
	}

	n := must(t, r.db, "secret.mkv")
	if !n.Encrypted() || !bytes.Equal(n.KeyID, encrypt.KeyID(e.Key)) {
		t.Fatalf("not recorded as encrypted: %+v", n)
	}
	segs, _ := r.db.Segments(bg, n.ID)
	for _, s := range segs {
		var stored bytes.Buffer
		if err := r.bot().ReadRange(bg, int(s.MessageID), 0, min(part, s.Size), &stored); err != nil {
			t.Fatal(err)
		}
		off := int64(s.Index) * segSize
		if bytes.Equal(stored.Bytes(), plain[off:off+int64(stored.Len())]) {
			t.Fatalf("segment %d is stored in the clear", s.Index)
		}
		// The database keeps the hash of the file's own bytes (download checks it);
		// the caption, visible in Telegram, must not carry it.
		want := sha256.Sum256(plain[off : off+s.Size])
		if !bytes.Equal(s.SHA256, want[:]) {
			t.Fatalf("segment %d: database hash is not the plain hash", s.Index)
		}
		if strings.Contains(r.ch.Caption(int(s.MessageID)), fmt.Sprintf("%x", want)) {
			t.Fatalf("segment %d: the caption fingerprints the plain bytes", s.Index)
		}
	}

	dst := filepath.Join(r.dir, "dst")
	if err := Download(bg, e, "secret.mkv", dst); err != nil || sum(t, src) != sum(t, dst) {
		t.Fatalf("download with the key: %v", err)
	}
	for name, key := range map[string][]byte{"no key": nil, "wrong key": testKey(2)} {
		e2 := r.env(r.bot())
		e2.Key = key
		out := filepath.Join(r.dir, "x-"+strings.ReplaceAll(name, " ", "-"))
		err := Download(bg, e2, "secret.mkv", out)
		want := encrypt.ErrNoKey
		if key != nil {
			want = encrypt.ErrWrongKey
		}
		if !errors.Is(err, want) {
			t.Fatalf("%s: got %v, want %v", name, err, want)
		}
		if _, err := os.Stat(out + ".part"); err == nil {
			t.Fatalf("%s: started writing before refusing", name)
		}
	}
}

// Files stored before a key was configured stay readable, and with no key a
// file is stored as before.
func TestPlainAndEncryptedFilesCoexist(t *testing.T) {
	r := newRig(t)
	src := r.file(t, "src", 2*segSize+5)
	if err := Upload(bg, r.env(r.bot()), src, "old.bin"); err != nil {
		t.Fatal(err)
	}
	e := r.env(r.bot())
	e.Key = testKey(3)
	if err := Upload(bg, e, src, "new.bin"); err != nil {
		t.Fatal(err)
	}
	if must(t, r.db, "old.bin").Encrypted() || !must(t, r.db, "new.bin").Encrypted() {
		t.Fatal("encryption flags are wrong")
	}
	for _, name := range []string{"old.bin", "new.bin"} {
		dst := filepath.Join(r.dir, "out-"+name)
		if err := Download(bg, e, name, dst); err != nil || sum(t, src) != sum(t, dst) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// A half-finished upload cannot be continued under another key setting.
func TestKeyChangedDropsAnUnfinishedUpload(t *testing.T) {
	r := newRig(t)
	e := r.env(r.bot())
	e.Key = testKey(4)
	plain := meta.Inode{}
	enc := meta.Inode{EncNonce: bytes.Repeat([]byte{1}, 16), KeyID: encrypt.KeyID(testKey(4))}
	if !e.keyChanged(plain) {
		t.Fatal("a clear upload continued as encrypted")
	}
	if e.keyChanged(enc) {
		t.Fatal("the same key counted as changed")
	}
	e.Key = testKey(5)
	if !e.keyChanged(enc) {
		t.Fatal("another key counted as the same")
	}
	e.Key = nil
	if !e.keyChanged(enc) {
		t.Fatal("an encrypted upload continued in the clear")
	}
	if e.keyChanged(plain) {
		t.Fatal("a clear upload counted as changed with no key")
	}
}
