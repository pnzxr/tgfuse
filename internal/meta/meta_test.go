package meta

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

var ctx = context.Background()

var sum = make([]byte, 32)

func open(t *testing.T) (*DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sub dir", "t.db") // space: the DSN must survive it
	d, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d, path
}

func must[T any](t *testing.T, v T, err error) T {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

type pair[T any] struct {
	v   T
	err error
}

func pr[T any](v T, err error) pair[T] { return pair[T]{v, err} }

func mustp[T any](t *testing.T, p pair[T]) T {
	t.Helper()
	return must(t, p.v, p.err)
}

func wantErr(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

func TestDefaultPath(t *testing.T) {
	t.Setenv(EnvDB, "/x/y.db")
	if p, _ := DefaultPath(); p != "/x/y.db" {
		t.Fatalf("got %q", p)
	}
	t.Setenv(EnvDB, "")
	t.Setenv("HOME", "/home/u")
	if p, _ := DefaultPath(); p != "/home/u/.local/share/tgfuse/tgfuse.db" {
		t.Fatalf("got %q", p)
	}
}

func TestOpenEmptyPathUsesEnv(t *testing.T) {
	p := filepath.Join(t.TempDir(), "a", "env.db")
	t.Setenv(EnvDB, p)
	d, err := Open(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	d.Close()
	if _, err := os.Stat(p); err != nil {
		t.Fatal(err)
	}
}

func TestPragmasAndReopen(t *testing.T) {
	d, path := open(t)
	var mode string
	var syncMode, fk, ver, busy int
	d.rd.QueryRow("PRAGMA journal_mode").Scan(&mode)
	d.rd.QueryRow("PRAGMA synchronous").Scan(&syncMode)
	d.rd.QueryRow("PRAGMA foreign_keys").Scan(&fk)
	d.rd.QueryRow("PRAGMA busy_timeout").Scan(&busy)
	d.rd.QueryRow("PRAGMA user_version").Scan(&ver)
	if mode != "wal" || syncMode != 1 || fk != 1 || busy != busyTimeoutMS || ver != len(migrations) {
		t.Fatalf("mode=%s sync=%d fk=%d busy=%d ver=%d", mode, syncMode, fk, busy, ver)
	}
	if _, err := d.rd.Exec("DELETE FROM inodes"); err == nil {
		t.Fatal("read pool accepted a write")
	}

	f := mustp(t, pr(d.CreateFile(ctx, RootID, "a", 1, 1)))
	d.Close()
	d2, err := Open(ctx, path) // migration must be a no-op now
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	if got := mustp(t, pr(d2.Lookup(ctx, RootID, "a"))); got.ID != f.ID {
		t.Fatalf("after reopen: %+v", got)
	}
}

func TestNewerSchemaRejected(t *testing.T) {
	d, path := open(t)
	if _, err := d.wr.Exec("PRAGMA user_version = 99"); err != nil {
		t.Fatal(err)
	}
	d.Close()
	if _, err := Open(ctx, path); err == nil || !strings.Contains(err.Error(), "newer") {
		t.Fatalf("got %v", err)
	}
}

func TestLookupUsesIndex(t *testing.T) {
	d, _ := open(t)
	var plan string
	rows, err := d.rd.Query("EXPLAIN QUERY PLAN " + inodeSelect + "WHERE i.parent_id = 1 AND i.name = 'x'")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var a, b, c int
		var detail string
		rows.Scan(&a, &b, &c, &detail)
		plan += detail + "\n"
	}
	if !strings.Contains(plan, "inodes_parent_name") {
		t.Fatalf("lookup does not use the (parent_id, name) index:\n%s", plan)
	}
}

func TestInodes(t *testing.T) {
	d, _ := open(t)

	root := mustp(t, pr(d.Get(ctx, RootID)))
	if !root.IsDir || root.Name != "" {
		t.Fatalf("root: %+v", root)
	}
	movies := mustp(t, pr(d.CreateDir(ctx, RootID, "movies")))
	f := mustp(t, pr(d.CreateFile(ctx, movies.ID, "a.mkv", 1234, 512)))
	if f.IsDir || f.Size != 1234 || f.SegSize != 512 || f.ParentID != movies.ID || f.MtimeNS == 0 {
		t.Fatalf("file: %+v", f)
	}
	mustp(t, pr(d.CreateFile(ctx, movies.ID, "0.mkv", 1, 1)))

	if got := mustp(t, pr(d.Lookup(ctx, movies.ID, "a.mkv"))); !reflect.DeepEqual(got, f) {
		t.Fatalf("lookup %+v != %+v", got, f)
	}
	if got := mustp(t, pr(d.Get(ctx, f.ID))); !reflect.DeepEqual(got, f) {
		t.Fatalf("get %+v != %+v", got, f)
	}
	list := mustp(t, pr(d.List(ctx, movies.ID)))
	if len(list) != 2 || list[0].Name != "0.mkv" || list[1].Name != "a.mkv" {
		t.Fatalf("list: %+v", list)
	}
	if got := mustp(t, pr(d.List(ctx, f.ID))); len(got) != 0 {
		t.Fatalf("list of a file: %+v", got)
	}

	_, err := d.Lookup(ctx, movies.ID, "nope")
	wantErr(t, err, ErrNotFound)
	_, err = d.Get(ctx, 9999)
	wantErr(t, err, ErrNotFound)
	_, err = d.CreateDir(ctx, movies.ID, "a.mkv")
	wantErr(t, err, ErrExists)
	_, err = d.CreateDir(ctx, f.ID, "x")
	wantErr(t, err, ErrNotDir)
	_, err = d.CreateDir(ctx, 9999, "x")
	wantErr(t, err, ErrNotFound)
	for _, bad := range []string{"", ".", "..", "a/b"} {
		_, err = d.CreateDir(ctx, RootID, bad)
		wantErr(t, err, ErrInvalid)
	}
	_, err = d.CreateFile(ctx, RootID, "z", 1, 0)
	wantErr(t, err, ErrInvalid)
	_, err = d.CreateFile(ctx, RootID, "z", -1, 1)
	wantErr(t, err, ErrInvalid)
	// An empty file is legal.
	mustp(t, pr(d.CreateFile(ctx, RootID, "empty", 0, 512)))
}

func TestRename(t *testing.T) {
	d, _ := open(t)
	a := mustp(t, pr(d.CreateDir(ctx, RootID, "a")))
	b := mustp(t, pr(d.CreateDir(ctx, a.ID, "b")))
	f := mustp(t, pr(d.CreateFile(ctx, RootID, "f", 5, 5)))
	mustp(t, pr(d.CreateFile(ctx, a.ID, "taken", 5, 5)))

	if err := d.Rename(ctx, f.ID, a.ID, "g"); err != nil { // move and rename
		t.Fatal(err)
	}
	if got := mustp(t, pr(d.Lookup(ctx, a.ID, "g"))); got.ID != f.ID {
		t.Fatalf("%+v", got)
	}
	_, err := d.Lookup(ctx, RootID, "f")
	wantErr(t, err, ErrNotFound)

	if err := d.Rename(ctx, f.ID, a.ID, "g"); err != nil { // onto itself is a no-op
		t.Fatal(err)
	}
	wantErr(t, d.Rename(ctx, f.ID, a.ID, "taken"), ErrExists)
	wantErr(t, d.Rename(ctx, a.ID, a.ID, "x"), ErrInvalid)   // into itself
	wantErr(t, d.Rename(ctx, a.ID, b.ID, "x"), ErrInvalid)   // into a descendant
	wantErr(t, d.Rename(ctx, RootID, a.ID, "x"), ErrInvalid) // the root
	wantErr(t, d.Rename(ctx, f.ID, f.ID, "x"), ErrNotDir)
	wantErr(t, d.Rename(ctx, 9999, RootID, "x"), ErrNotFound)
	wantErr(t, d.Rename(ctx, f.ID, 9999, "x"), ErrNotFound)
	wantErr(t, d.Rename(ctx, f.ID, RootID, "a/b"), ErrInvalid)
	if err := d.Rename(ctx, b.ID, RootID, "b"); err != nil { // moving a dir out is fine
		t.Fatal(err)
	}
}

func TestSegmentsLifecycle(t *testing.T) {
	d, _ := open(t)
	dir := mustp(t, pr(d.CreateDir(ctx, RootID, "d")))
	f := mustp(t, pr(d.CreateFile(ctx, RootID, "f", 300, 100)))

	for _, i := range []int{2, 0, 1} { // out of order on purpose
		if err := d.AddSegment(ctx, f.ID, i, 100); err != nil {
			t.Fatal(err)
		}
	}
	segs := mustp(t, pr(d.Segments(ctx, f.ID)))
	if len(segs) != 3 || segs[0].Index != 0 || segs[2].Index != 2 || segs[0].State != SegPending || segs[0].MessageID != 0 {
		t.Fatalf("%+v", segs)
	}

	if err := d.SetSegmentState(ctx, f.ID, 1, SegUploading); err != nil {
		t.Fatal(err)
	}
	if err := d.CommitSegment(ctx, f.ID, 1, -1001234, 77, sum); err != nil {
		t.Fatal(err)
	}
	want := Segment{InodeID: f.ID, Index: 1, Size: 100, State: SegCommitted, ChannelID: -1001234, MessageID: 77, SHA256: sum}
	if got := mustp(t, pr(d.Segments(ctx, f.ID)))[1]; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v want %+v", got, want)
	}
	// Failing a committed segment clears its location.
	if err := d.SetSegmentState(ctx, f.ID, 1, SegFailed); err != nil {
		t.Fatal(err)
	}
	if got := mustp(t, pr(d.Segments(ctx, f.ID)))[1]; got.State != SegFailed || got.ChannelID != 0 || got.MessageID != 0 {
		t.Fatalf("%+v", got)
	}

	wantErr(t, d.AddSegment(ctx, f.ID, 1, 100), ErrExists)
	wantErr(t, d.AddSegment(ctx, dir.ID, 0, 100), ErrInvalid)
	wantErr(t, d.AddSegment(ctx, 9999, 0, 100), ErrNotFound)
	wantErr(t, d.AddSegment(ctx, f.ID, -1, 100), ErrInvalid)
	wantErr(t, d.AddSegment(ctx, f.ID, 5, 0), ErrInvalid)
	wantErr(t, d.CommitSegment(ctx, f.ID, 9, 1, 1, sum), ErrNotFound)
	wantErr(t, d.CommitSegment(ctx, f.ID, 0, 0, 1, sum), ErrInvalid)
	wantErr(t, d.CommitSegment(ctx, f.ID, 0, 1, 0, sum), ErrInvalid)
	wantErr(t, d.SetSegmentState(ctx, f.ID, 9, SegFailed), ErrNotFound)
	wantErr(t, d.SetSegmentState(ctx, f.ID, 0, "bogus"), ErrInvalid)
	wantErr(t, d.SetSegmentState(ctx, f.ID, 0, SegCommitted), ErrInvalid)

	if got := mustp(t, pr(d.Segments(ctx, 9999))); len(got) != 0 {
		t.Fatalf("%+v", got)
	}
}

func TestDelete(t *testing.T) {
	d, _ := open(t)
	dir := mustp(t, pr(d.CreateDir(ctx, RootID, "d")))
	f := mustp(t, pr(d.CreateFile(ctx, dir.ID, "f", 200, 100)))
	must(t, struct{}{}, d.AddSegment(ctx, f.ID, 0, 100))
	must(t, struct{}{}, d.AddSegment(ctx, f.ID, 1, 100))
	must(t, struct{}{}, d.CommitSegment(ctx, f.ID, 0, -100, 5, sum))

	_, err := d.Delete(ctx, dir.ID)
	wantErr(t, err, ErrNotEmpty)
	_, err = d.Delete(ctx, RootID)
	wantErr(t, err, ErrInvalid)
	_, err = d.Delete(ctx, 9999)
	wantErr(t, err, ErrNotFound)

	segs := mustp(t, pr(d.Delete(ctx, f.ID))) // caller needs these to delete the messages
	if len(segs) != 2 || segs[0].MessageID != 5 || segs[0].ChannelID != -100 {
		t.Fatalf("%+v", segs)
	}
	var n int
	d.rd.QueryRow("SELECT (SELECT count(*) FROM files) + (SELECT count(*) FROM segments)").Scan(&n)
	if n != 0 {
		t.Fatalf("%d leftover rows", n)
	}
	if got := mustp(t, pr(d.Delete(ctx, dir.ID))); len(got) != 0 { // now empty
		t.Fatalf("%+v", got)
	}
	// The name is reusable.
	mustp(t, pr(d.CreateDir(ctx, RootID, "d")))
}

func TestClosedAndCancelled(t *testing.T) {
	d, _ := open(t)
	c, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := d.CreateDir(c, RootID, "x"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if _, err := d.Lookup(c, RootID, "x"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	d.Close()
	d.Close() // idempotent
	_, err := d.CreateDir(ctx, RootID, "x")
	wantErr(t, err, ErrClosed)
}

// Readers must never see errors (SQLITE_BUSY) or go backwards while many
// goroutines write.
func TestConcurrentReadsDuringWrites(t *testing.T) {
	d, _ := open(t)
	const writers, perWriter, readers = 4, 40, 6

	var wg sync.WaitGroup
	stop := make(chan struct{})
	errc := make(chan error, writers+readers)

	var rwg sync.WaitGroup
	for r := 0; r < readers; r++ {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			last := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				list, err := d.List(ctx, RootID)
				if err != nil {
					errc <- fmt.Errorf("list: %w", err)
					return
				}
				if len(list) < last {
					errc <- fmt.Errorf("list shrank %d -> %d", last, len(list))
					return
				}
				last = len(list)
				if len(list) > 0 {
					if _, err := d.Lookup(ctx, RootID, list[0].Name); err != nil {
						errc <- fmt.Errorf("lookup: %w", err)
						return
					}
					if _, err := d.Segments(ctx, list[0].ID); err != nil {
						errc <- fmt.Errorf("segments: %w", err)
						return
					}
				}
			}
		}()
	}
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				f, err := d.CreateFile(ctx, RootID, fmt.Sprintf("w%d-%d", w, i), 100, 100)
				if err == nil {
					err = d.AddSegment(ctx, f.ID, 0, 100)
				}
				if err == nil {
					err = d.CommitSegment(ctx, f.ID, 0, -1, int64(i+1), sum)
				}
				if err != nil {
					errc <- fmt.Errorf("writer: %w", err)
					return
				}
			}
		}()
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(stop); rwg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("timeout")
	}
	select {
	case err := <-errc:
		t.Fatal(err)
	default:
	}
	if list := mustp(t, pr(d.List(ctx, RootID))); len(list) != writers*perWriter {
		t.Fatalf("got %d files, want %d", len(list), writers*perWriter)
	}
}

func TestUploadHiddenUntilFinish(t *testing.T) {
	d, _ := open(t)
	f := mustp(t, pr(d.CreateUpload(ctx, RootID, "a", 150, 100, "u-1")))
	if _, err := d.Lookup(ctx, RootID, "a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("pending file visible: %v", err)
	}
	if l := mustp(t, pr(d.List(ctx, RootID))); len(l) != 0 {
		t.Fatalf("pending file listed: %v", l)
	}
	if p := mustp(t, pr(d.Pending(ctx, RootID, "a"))); p.Ready || p.UUID != "u-1" {
		t.Fatalf("pending: %+v", p)
	}
	wantErr(t, d.Finish(ctx, f.ID), ErrInvalid) // no segments yet
	must(t, struct{}{}, d.AddSegment(ctx, f.ID, 0, 100))
	must(t, struct{}{}, d.AddSegment(ctx, f.ID, 1, 50))
	must(t, struct{}{}, d.CommitSegment(ctx, f.ID, 0, -100, 5, sum))
	wantErr(t, d.Finish(ctx, f.ID), ErrInvalid) // one still pending
	must(t, struct{}{}, d.CommitSegment(ctx, f.ID, 1, -100, 6, sum))
	must(t, struct{}{}, d.Finish(ctx, f.ID))
	if g := mustp(t, pr(d.Lookup(ctx, RootID, "a"))); !g.Ready {
		t.Fatalf("not ready after Finish: %+v", g)
	}
}

func perm(t *testing.T, p string) os.FileMode {
	t.Helper()
	st, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	return st.Mode().Perm()
}

// The database holds the whole file tree and where every segment lives; it
// and its WAL/SHM files are private to the user (an existing one is tightened).
func TestDatabaseFilesArePrivate(t *testing.T) {
	d, path := open(t)
	if _, err := d.CreateDir(ctx, RootID, "w"); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{path, path + "-wal", path + "-shm"} {
		if _, err := os.Stat(p); err != nil {
			continue
		}
		if m := perm(t, p); m&0o077 != 0 {
			t.Errorf("%s is %o", p, m)
		}
	}
	d.Close()

	// A database that an older version created world-readable is tightened.
	os.Chmod(path, 0o644)
	d3, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer d3.Close()
	if _, err := d3.CreateDir(ctx, RootID, "y"); err != nil {
		t.Fatal(err)
	}
	if m := perm(t, path); m&0o077 != 0 {
		t.Errorf("existing database left at %o", m)
	}
	for _, p := range []string{path + "-wal", path + "-shm"} {
		if _, err := os.Stat(p); err == nil {
			if m := perm(t, p); m&0o077 != 0 {
				t.Errorf("%s is %o", p, m)
			}
		}
	}
}

func TestEncryptionIsRecordedOnlyBeforeFinish(t *testing.T) {
	d, _ := open(t)
	f := mustp(t, pr(d.CreateUpload(ctx, RootID, "f", 10, 10, "u")))
	if f.Encrypted() {
		t.Fatal("a new upload is marked encrypted")
	}
	nonce, id := bytes.Repeat([]byte{7}, 16), []byte("keyidkey")
	if err := d.SetEncryption(ctx, f.ID, nonce, id); err != nil {
		t.Fatal(err)
	}
	got := mustp(t, pr(d.Pending(ctx, RootID, "f")))
	if !got.Encrypted() || !bytes.Equal(got.EncNonce, nonce) || !bytes.Equal(got.KeyID, id) {
		t.Fatalf("not stored: %+v", got)
	}
	if err := d.AddSegment(ctx, f.ID, 0, 10); err != nil {
		t.Fatal(err)
	}
	if err := d.CommitSegment(ctx, f.ID, 0, -1001, 5, make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	if err := d.Finish(ctx, f.ID); err != nil {
		t.Fatal(err)
	}
	if err := d.SetEncryption(ctx, f.ID, nonce, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a finished file's encryption was changed: %v", err)
	}
	if err := d.SetEncryption(ctx, f.ID, nil, id); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty nonce: %v", err)
	}
	plain := mustp(t, pr(d.CreateUpload(ctx, RootID, "g", 1, 1, "v")))
	_ = plain
	if mustp(t, pr(d.Lookup(ctx, RootID, "f"))).Encrypted() != true {
		t.Fatal("encryption lost after Finish")
	}
}
