package fsops

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/pnzxr/tgfuse/internal/engine/cache"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/pool"
	"github.com/pnzxr/tgfuse/internal/tg"
	"github.com/pnzxr/tgfuse/internal/transfer"
)

const (
	part    = 1024
	segSize = 3000
	chanID  = -1001
)

var bg = context.Background()

// delBot records every DeleteMessages call and can be made to fail.
type delBot struct {
	tg.Transport
	mu    sync.Mutex
	calls [][]int
	fail  error
}

func (b *delBot) DeleteMessages(ctx context.Context, ids []int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.fail != nil {
		return b.fail
	}
	b.calls = append(b.calls, append([]int(nil), ids...))
	return b.Transport.DeleteMessages(ctx, ids)
}

type rig struct {
	db  *meta.DB
	ch  *tg.MockChannel
	bot *delBot
	p   *pool.Pool
	env *transfer.Env
	dir string
}

func newRig(t *testing.T) *rig {
	t.Helper()
	dir := t.TempDir()
	db, err := meta.Open(bg, filepath.Join(dir, "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ch := tg.NewMockChannel()
	bot := &delBot{Transport: ch.NewBot(part)}
	p, err := pool.New([]tg.Transport{bot}, pool.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return &rig{db: db, ch: ch, bot: bot, p: p, dir: dir,
		env: &transfer.Env{DB: db, P: p, ChannelID: chanID, SegSize: segSize, PartSize: part, Parallel: 2}}
}

func (r *rig) upload(t *testing.T, remote string, size int) {
	t.Helper()
	local := filepath.Join(r.dir, "src")
	if err := os.WriteFile(local, make([]byte, size), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := transfer.Upload(bg, r.env, local, remote); err != nil {
		t.Fatal(err)
	}
}

func (r *rig) exists(p string) bool {
	parts, _ := split(p)
	_, err := resolve(bg, r.db, parts)
	return err == nil
}

func TestMkdir(t *testing.T) {
	r := newRig(t)
	if err := Mkdir(bg, r.db, "/a/b/c"); err != nil || !r.exists("a/b/c") {
		t.Fatalf("%v", err)
	}
	if err := Mkdir(bg, r.db, "a/b/c"); !errors.Is(err, meta.ErrExists) {
		t.Fatalf("existing: %v", err)
	}
	if err := Mkdir(bg, r.db, "a/b/d"); err != nil { // parents may exist
		t.Fatal(err)
	}
	r.upload(t, "a/file", 10)
	if err := Mkdir(bg, r.db, "a/file/x"); err == nil {
		t.Fatal("made a directory inside a file")
	}
	if err := Mkdir(bg, r.db, "a/file"); !errors.Is(err, meta.ErrExists) {
		t.Fatalf("over a file: %v", err)
	}
	if err := Mkdir(bg, r.db, "///"); err == nil {
		t.Fatal("empty path")
	}
	if r.ch.Messages() != 1 {
		t.Fatalf("mkdir touched Telegram: %d messages", r.ch.Messages())
	}
}

func TestMove(t *testing.T) {
	r := newRig(t)
	r.upload(t, "a/f", 100)
	Mkdir(bg, r.db, "dir")
	before := r.ch.Messages()

	if err := Move(bg, r.db, "a/f", "a/g"); err != nil || r.exists("a/f") || !r.exists("a/g") {
		t.Fatalf("rename: %v", err)
	}
	if err := Move(bg, r.db, "a/g", "dir"); err != nil || !r.exists("dir/g") { // into a directory
		t.Fatalf("into dir: %v", err)
	}
	if err := Move(bg, r.db, "dir/g", "moved/h"); err == nil { // missing parent
		t.Fatal("moved into a missing directory")
	}
	r.upload(t, "x", 5)
	if err := Move(bg, r.db, "x", "dir/g"); !errors.Is(err, meta.ErrExists) { // never replaces
		t.Fatalf("replace: %v", err)
	}
	if err := Move(bg, r.db, "nope", "y"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("missing source: %v", err)
	}
	if err := Move(bg, r.db, "dir", "dir/sub"); err == nil { // into itself
		t.Fatal("moved a directory into itself")
	}
	if err := Move(bg, r.db, "x/y", "z"); err == nil {
		t.Fatal("path through a file")
	}
	if r.ch.Messages() != before+1 {
		t.Fatal("mv touched Telegram")
	}
	// The file still downloads under its new name.
	out := filepath.Join(r.dir, "out")
	if err := transfer.Download(bg, r.env, "dir/g", out); err != nil {
		t.Fatal(err)
	}
}

func TestRemoveHidesAtOnceAndQueuesMessages(t *testing.T) {
	r := newRig(t)
	r.upload(t, "m/big", 7*segSize+1) // 8 segments
	r.upload(t, "m/keep", 10)
	n, err := Remove(bg, r.db, "m/big")
	if err != nil || n != 8 {
		t.Fatalf("queued %d: %v", n, err)
	}
	if r.exists("m/big") || !r.exists("m/keep") {
		t.Fatal("wrong files left")
	}
	if r.ch.Messages() != 9 { // nothing deleted from Telegram yet
		t.Fatalf("%d messages", r.ch.Messages())
	}
	if ts, _ := r.db.Tombstones(bg, 100); len(ts) != 8 {
		t.Fatalf("%d tombstones", len(ts))
	}
	if _, err := Remove(bg, r.db, "m"); !errors.Is(err, meta.ErrNotEmpty) {
		t.Fatalf("non-empty dir: %v", err)
	}
	if _, err := Remove(bg, r.db, "m/none"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
	// The name is free again, and a new file with it is unrelated to the old messages.
	r.upload(t, "m/big", 5)
	if r.ch.Messages() != 10 {
		t.Fatalf("%d messages", r.ch.Messages())
	}
}

func TestPurgeRemovesInBatches(t *testing.T) {
	r := newRig(t)
	r.upload(t, "f", 6*segSize+1) // 7 segments
	r.upload(t, "g", 10)
	Remove(bg, r.db, "f")
	pg := &Purger{DB: r.db, Pool: r.p, ChannelID: chanID, Batch: 3}
	n, err := pg.Once(bg)
	if err != nil || n != 7 {
		t.Fatalf("removed %d: %v", n, err)
	}
	if len(r.bot.calls) != 3 || len(r.bot.calls[0]) != 3 || len(r.bot.calls[2]) != 1 { // 3+3+1
		t.Fatalf("calls %v", r.bot.calls)
	}
	if r.ch.Messages() != 1 { // only g's segment is left
		t.Fatalf("%d messages", r.ch.Messages())
	}
	if ts, _ := r.db.Tombstones(bg, 10); len(ts) != 0 {
		t.Fatalf("%d tombstones left", len(ts))
	}
	if n, err := pg.Once(bg); n != 0 || err != nil {
		t.Fatalf("second pass: %d %v", n, err)
	}
}

func TestPurgeFailureKeepsTombstonesAndRetries(t *testing.T) {
	r := newRig(t)
	r.upload(t, "f", 2*segSize+1)
	Remove(bg, r.db, "f")
	pg := &Purger{DB: r.db, Pool: r.p, ChannelID: chanID, Batch: 2}
	r.bot.fail = pool.Permanent(errors.New("telegram says no"))
	if n, err := pg.Once(bg); n != 0 || err == nil {
		t.Fatalf("%d %v", n, err)
	}
	if ts, _ := r.db.Tombstones(bg, 10); len(ts) != 3 || r.ch.Messages() != 3 {
		t.Fatalf("%d tombstones, %d messages", len(ts), r.ch.Messages())
	}
	r.bot.fail = nil
	if n, err := pg.Once(bg); n != 3 || err != nil || r.ch.Messages() != 0 {
		t.Fatalf("retry: %d %v, %d messages", n, err, r.ch.Messages())
	}
}

func TestPurgeSparesMessagesInUseAndOtherChannels(t *testing.T) {
	r := newRig(t)
	r.upload(t, "f", 2*segSize+1) // 3 segments
	segs := func() []meta.Segment {
		ino, _ := r.db.Lookup(bg, meta.RootID, "f")
		s, _ := r.db.Segments(bg, ino.ID)
		return s
	}()
	busy := segs[1].MessageID
	Remove(bg, r.db, "f")
	open := true
	pg := &Purger{DB: r.db, Pool: r.p, ChannelID: chanID, InUse: func(id int64) bool { return open && id == busy }}
	if n, err := pg.Once(bg); n != 2 || err != nil || r.ch.Messages() != 1 {
		t.Fatalf("%d %v, %d messages", n, err, r.ch.Messages())
	}
	open = false // the reader closed the file
	if n, err := pg.Once(bg); n != 1 || err != nil || r.ch.Messages() != 0 {
		t.Fatalf("%d %v, %d messages", n, err, r.ch.Messages())
	}

	r.upload(t, "h", 10)
	Remove(bg, r.db, "h")
	other := &Purger{DB: r.db, Pool: r.p, ChannelID: -999} // a different channel is not ours to touch
	if n, _ := other.Once(bg); n != 0 {
		t.Fatalf("removed %d messages of another channel", n)
	}
	if ts, _ := r.db.Tombstones(bg, 10); len(ts) != 1 {
		t.Fatalf("%d tombstones", len(ts))
	}
}

func TestPurgerRunStopsWithContext(t *testing.T) {
	r := newRig(t)
	r.upload(t, "f", 10)
	Remove(bg, r.db, "f")
	ctx, cancel := context.WithCancel(bg)
	done := make(chan struct{})
	go func() {
		(&Purger{DB: r.db, Pool: r.p, ChannelID: chanID}).Run(ctx, 1<<40, nil)
		close(done)
	}()
	for r.ch.Messages() != 0 { // first pass runs immediately
		select {
		case <-done:
			t.Fatal("stopped early")
		default:
		}
	}
	cancel()
	<-done
}

func TestMountLock(t *testing.T) {
	db := filepath.Join(t.TempDir(), "x.db")
	unlock, err := LockMount(db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LockMount(db); !errors.Is(err, ErrMounted) {
		t.Fatalf("second lock: %v", err)
	}
	unlock()
	u2, err := LockMount(db)
	if err != nil {
		t.Fatalf("after unlock: %v", err)
	}
	u2()
}

func TestPurgeAndSweepDropCachedBlocksOfDeletedFiles(t *testing.T) {
	r := newRig(t)
	r.upload(t, "gone", 2*segSize+1)
	r.upload(t, "kept", 10)
	segsOf := func(name string) []meta.Segment {
		ino, _ := r.db.Lookup(bg, meta.RootID, name)
		s, _ := r.db.Segments(bg, ino.ID)
		return s
	}
	gone, kept := segsOf("gone"), segsOf("kept")
	ca, err := cache.Open(cache.Options{Dir: t.TempDir(), MemBytes: 1 << 20, DiskBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	for _, sg := range append(append([]meta.Segment{}, gone...), kept...) {
		ca.PutPinned(cache.Key{Chan: sg.ChannelID, Seg: sg.MessageID, Block: 0}, []byte("data"))
	}

	// 1. The purger tells the cache about messages it removed.
	Remove(bg, r.db, "gone")
	pg := &Purger{DB: r.db, Pool: r.p, ChannelID: chanID, OnRemoved: func(ids []int64) {
		ca.DropSegments(chanID, ids)
	}}
	if n, err := pg.Once(bg); n != 3 || err != nil {
		t.Fatalf("%d %v", n, err)
	}
	for _, sg := range gone {
		if ca.Pinned(cache.Key{Chan: sg.ChannelID, Seg: sg.MessageID}) {
			t.Fatal("pin of a deleted file survived the purge")
		}
	}
	if !ca.Pinned(cache.Key{Chan: chanID, Seg: kept[0].MessageID}) {
		t.Fatal("pin of a live file dropped")
	}

	// 2. A file deleted while no mount ran: the sweep at the next start finds it.
	ca.PutPinned(cache.Key{Chan: chanID, Seg: 424242, Block: 3}, []byte("orphan"))
	ca.Put(cache.Key{Chan: chanID, Seg: 424243, Block: 0}, []byte("orphan"))
	otherChan := cache.Key{Chan: chanID - 1, Seg: kept[0].MessageID, Block: 0} // live message id, wrong channel
	ca.Put(otherChan, []byte("orphan"))
	if err := SweepCache(bg, r.db, ca); err != nil {
		t.Fatal(err)
	}
	if ca.Pinned(cache.Key{Chan: chanID, Seg: 424242, Block: 3}) || ca.Has(cache.Key{Chan: chanID, Seg: 424243}, 6) {
		t.Fatal("orphans survived the sweep")
	}
	if ca.Has(otherChan, 6) {
		t.Fatal("the sweep kept a block of another channel because the message id matches")
	}
	if !ca.Pinned(cache.Key{Chan: chanID, Seg: kept[0].MessageID}) {
		t.Fatal("sweep dropped a live file's pin")
	}
}

func TestRemoveAllDeletesATreeAndQueuesItsMessages(t *testing.T) {
	r := newRig(t)
	r.upload(t, "s/a/one", 2*segSize+1) // 3 segments
	r.upload(t, "s/a/b/two", 10)        // 1
	r.upload(t, "s/three", segSize)     // 1
	r.upload(t, "keep", 10)
	isDir, files, size, err := TreeInfo(bg, r.db, "s")
	if err != nil || !isDir || files != 3 || size != 2*segSize+1+10+segSize {
		t.Fatalf("TreeInfo: %v %d %d %v", isDir, files, size, err)
	}
	n, err := RemoveAll(bg, r.db, "s")
	if err != nil || n != 5 {
		t.Fatalf("queued %d: %v", n, err)
	}
	if r.exists("s") || r.exists("s/a/one") || !r.exists("keep") {
		t.Fatal("wrong files left")
	}
	if ts, _ := r.db.Tombstones(bg, 100); len(ts) != 5 {
		t.Fatalf("%d tombstones", len(ts))
	}
	if _, err := RemoveAll(bg, r.db, "/"); err == nil {
		t.Fatal("the root must not be deletable")
	}
	if _, err := RemoveAll(bg, r.db, "s"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
}
