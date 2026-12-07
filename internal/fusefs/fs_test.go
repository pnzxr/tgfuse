package fusefs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/pnzxr/tgfuse/internal/config"
	"github.com/pnzxr/tgfuse/internal/engine/cache"
	"github.com/pnzxr/tgfuse/internal/engine/reader"
	"github.com/pnzxr/tgfuse/internal/fsops"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/pool"
	"github.com/pnzxr/tgfuse/internal/tg"
	"github.com/pnzxr/tgfuse/internal/transfer"
)

const (
	part    = 4096
	segSize = 3*part + 1000 // segments end mid-part
	block   = 2 * part
)

var bg = context.Background()

type counting struct {
	tg.Transport
	reads atomic.Int32
}

func (c *counting) ReadRange(ctx context.Context, id int, off, n int64, w io.Writer) error {
	c.reads.Add(1)
	return c.Transport.ReadRange(ctx, id, off, n, w)
}

type rig struct {
	ca  *cache.Cache
	ch  *tg.MockChannel
	db  *meta.DB
	env *transfer.Env
	bot *counting
	fs  *FS
}

func newRig(t *testing.T, o Options, segSz int64) *rig {
	t.Helper()
	db, err := meta.Open(bg, filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ch := tg.NewMockChannel()
	bot := &counting{Transport: ch.NewBot(part)}
	p, err := pool.New([]tg.Transport{bot}, pool.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	ca, err := cache.Open(cache.Options{Dir: t.TempDir(), MemBytes: 4 * block, DiskBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(bg)
	t.Cleanup(cancel)
	return &rig{ca: ca, ch: ch, db: db, bot: bot,
		fs:  &FS{DB: db, Src: reader.New(ctx, p, ca, block), Opt: o, ChannelID: -1001},
		env: &transfer.Env{DB: db, P: p, ChannelID: -1001, SegSize: segSz, PartSize: part, Parallel: 2}}
}

func (r *rig) upload(t *testing.T, remote string, data []byte) {
	t.Helper()
	local := filepath.Join(t.TempDir(), "src")
	if err := os.WriteFile(local, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := transfer.Upload(bg, r.env, local, remote); err != nil {
		t.Fatal(err)
	}
}

// canMount reports whether this machine can really mount FUSE filesystems:
// the kernel device must exist (on macOS only once macFUSE's extension is
// approved and loaded; before that, mounting just hangs).
func canMount() bool {
	devs := []string{"/dev/fuse"}
	if runtime.GOOS == "darwin" {
		devs = []string{"/dev/macfuse0", "/dev/osxfuse0"}
	}
	for _, d := range devs {
		if _, err := os.Stat(d); err == nil {
			return true
		}
	}
	return false
}

// mount mounts r on a temp dir, or skips the test.
func (r *rig) mount(t *testing.T) string {
	t.Helper()
	if !canMount() {
		t.Skip("FUSE is not available on this machine; run this test where it is")
	}
	dir := t.TempDir()
	srv, err := Mount(dir, r.fs)
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() {
		for range 20 { // busy until the last user closes its files
			if srv.Unmount() == nil {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		srv.Wait()
	})
	return dir
}

// kern drives the node filesystem the way the kernel does, without a mount.
type kern struct {
	t   *testing.T
	raw fuse.RawFileSystem
}

func (r *rig) kern(t *testing.T) kern {
	root, opts := r.fs.build()
	return kern{t, fs.NewNodeFS(root, opts)}
}

func hdr(id uint64) fuse.InHeader { return fuse.InHeader{NodeId: id} }

func (k kern) lookup(parent uint64, name string) (fuse.EntryOut, fuse.Status) {
	var out fuse.EntryOut
	st := k.raw.Lookup(nil, &fuse.InHeader{NodeId: parent}, name, &out)
	if st == fuse.OK && out.NodeId == 0 { // a negative entry: go-fuse caches ENOENT this way
		st = fuse.ENOENT
	}
	return out, st
}

// walk resolves a slash path from the root.
func (k kern) walk(p string) (fuse.EntryOut, fuse.Status) {
	out := fuse.EntryOut{NodeId: 1}
	for _, name := range strings.Split(strings.Trim(p, "/"), "/") {
		if name == "" {
			break
		}
		var st fuse.Status
		if out, st = k.lookup(out.NodeId, name); st != fuse.OK {
			return out, st
		}
	}
	return out, fuse.OK
}

func (k kern) readdir(id uint64) ([]fuse.DirEntry, fuse.Status) {
	var open fuse.OpenOut
	if st := k.raw.OpenDir(nil, &fuse.OpenIn{InHeader: hdr(id)}, &open); st != fuse.OK {
		return nil, st
	}
	defer k.raw.ReleaseDir(&fuse.ReleaseIn{InHeader: hdr(id), Fh: open.Fh})
	list := fuse.NewDirEntryList(make([]byte, 1<<16), 0)
	if st := k.raw.ReadDir(nil, &fuse.ReadIn{InHeader: hdr(id), Fh: open.Fh, Size: 1 << 16}, list); st != fuse.OK {
		return nil, st
	}
	ents, err := fuse.ParseDirEntries(list.Bytes())
	if err != nil {
		k.t.Fatal(err)
	}
	return ents, fuse.OK
}

func (k kern) open(id uint64, flags uint32) (uint64, fuse.Status) {
	var out fuse.OpenOut
	st := k.raw.Open(nil, &fuse.OpenIn{InHeader: hdr(id), Flags: flags}, &out)
	return out.Fh, st
}

func (k kern) read(id, fh uint64, off int64, n int) ([]byte, fuse.Status) {
	buf := make([]byte, n)
	res, st := k.raw.Read(nil, &fuse.ReadIn{InHeader: hdr(id), Fh: fh, Offset: uint64(off), Size: uint32(n)}, buf)
	if st != fuse.OK {
		return nil, st
	}
	b, _ := res.Bytes(buf)
	return append([]byte(nil), b...), fuse.OK
}

func random(n int, seed uint64) []byte {
	b := make([]byte, n)
	rng := rand.New(rand.NewPCG(seed, 5))
	for i := range b {
		b[i] = byte(rng.UintN(256))
	}
	return b
}

func TestLookupGetattrReaddirStatfsNeverTouchTelegram(t *testing.T) {
	r := newRig(t, Options{UID: 501, GID: 20}, segSize)
	r.upload(t, "movies/2024/a.mkv", random(10_000, 1))
	r.upload(t, "movies/b.txt", random(5, 2))
	r.upload(t, "z", random(0, 3))
	r.bot.reads.Store(0)
	k := r.kern(t)

	root, st := k.readdir(1)
	if st != fuse.OK || len(root) != 2 || root[0].Name != "movies" || root[0].Mode&syscall.S_IFMT != syscall.S_IFDIR || root[1].Name != "z" {
		t.Fatalf("%v %v", root, st)
	}
	movies, st := k.walk("movies")
	if st != fuse.OK {
		t.Fatal(st)
	}
	ents, st := k.readdir(movies.NodeId)
	if st != fuse.OK || len(ents) != 2 || ents[0].Name != "2024" || ents[1].Name != "b.txt" || ents[1].Mode&syscall.S_IFMT != syscall.S_IFREG {
		t.Fatalf("%v %v", ents, st)
	}

	a, st := k.walk("movies/2024/a.mkv")
	if st != fuse.OK || a.Size != 10_000 || a.Mode != syscall.S_IFREG|0o444 || a.Uid != 501 || a.Gid != 20 || a.Nlink != 1 {
		t.Fatalf("%+v %v", a.Attr, st)
	}
	if d := time.Since(a.ModTime()); d < 0 || d > time.Hour {
		t.Fatalf("mtime %v", a.ModTime())
	}
	var attr fuse.AttrOut
	if st := k.raw.GetAttr(nil, &fuse.GetAttrIn{InHeader: hdr(a.NodeId)}, &attr); st != fuse.OK || attr.Size != 10_000 || attr.Ino != a.Ino {
		t.Fatalf("%+v %v", attr, st)
	}
	if st := k.raw.GetAttr(nil, &fuse.GetAttrIn{InHeader: hdr(1)}, &attr); st != fuse.OK || attr.Mode != syscall.S_IFDIR|0o755 {
		t.Fatalf("root %+v %v", attr, st)
	}
	if _, st := k.walk("movies/nope"); st != fuse.ENOENT {
		t.Fatalf("missing: %v", st)
	}
	if _, st := k.lookup(a.NodeId, "x"); st != fuse.ENOTDIR && st != fuse.ENOENT {
		t.Fatalf("lookup inside a file: %v", st)
	}
	if st := k.raw.OpenDir(nil, &fuse.OpenIn{InHeader: hdr(a.NodeId)}, &fuse.OpenOut{}); st != fuse.ENOTDIR {
		t.Fatalf("opendir on a file: %v", st)
	}
	if _, st := k.open(movies.NodeId, syscall.O_RDONLY); st != fuse.EISDIR {
		t.Fatalf("open a dir as a file: %v", st)
	}

	var sf fuse.StatfsOut
	if st := k.raw.StatFs(nil, &fuse.InHeader{NodeId: 1}, &sf); st != fuse.OK {
		t.Fatal(st)
	}
	if sf.Blocks*uint64(sf.Bsize) < 1<<49 || (sf.Blocks-sf.Bfree)*uint64(sf.Bsize) != 3*uint64(sf.Bsize) { // 10,005 bytes = 3 blocks
		t.Fatalf("statfs %+v", sf)
	}
	if n := r.bot.reads.Load(); n != 0 {
		t.Fatalf("metadata calls caused %d Telegram reads", n)
	}
}

func TestIncompleteUploadIsInvisible(t *testing.T) {
	r := newRig(t, Options{}, segSize)
	ino, err := r.db.CreateUpload(bg, meta.RootID, "half", 100, segSize, "u")
	if err != nil || ino.Ready {
		t.Fatalf("%v %+v", err, ino)
	}
	k := r.kern(t)
	if ents, _ := k.readdir(1); len(ents) != 0 {
		t.Fatalf("%v", ents)
	}
	if _, st := k.walk("half"); st != fuse.ENOENT {
		t.Fatalf("%v", st)
	}
}

func TestStatfsMath(t *testing.T) {
	var out fuse.StatfsOut
	fillStatfs(&out, 1<<50, 10_000)
	if out.Blocks != 1<<38 || out.Blocks-out.Bfree != 3 || out.Bavail != out.Bfree || out.NameLen != 255 {
		t.Fatalf("%+v", out)
	}
	fillStatfs(&out, 1<<20, 1<<40) // more used than the virtual size: clamp, never underflow
	if out.Bfree != 0 {
		t.Fatalf("%+v", out)
	}
}

func TestOpenReadReleaseRandomRanges(t *testing.T) {
	r := newRig(t, Options{}, segSize)
	size := 9*segSize + 321
	data := random(size, 3)
	r.upload(t, "f.bin", data)
	k := r.kern(t)
	f, st := k.walk("f.bin")
	if st != fuse.OK {
		t.Fatal(st)
	}
	fh, st := k.open(f.NodeId, syscall.O_RDONLY)
	if st != fuse.OK {
		t.Fatal(st)
	}
	defer k.raw.Release(nil, &fuse.ReleaseIn{InHeader: hdr(f.NodeId), Fh: fh})
	rng := rand.New(rand.NewPCG(8, 9))
	for range 300 {
		off := int64(rng.IntN(size + 500))
		n := rng.IntN(4*segSize) + 1
		got, st := k.read(f.NodeId, fh, off, n)
		want := data[min(off, int64(size)):min(off+int64(n), int64(size))]
		if st != fuse.OK || !bytes.Equal(got, want) {
			t.Fatalf("read %d+%d: status %v, got %d bytes, want %d", off, n, st, len(got), len(want))
		}
	}
	// FUSE-sized sequential read of the whole file, 128 KiB at a time.
	var all []byte
	for off := 0; ; off += 128 << 10 {
		b, st := k.read(f.NodeId, fh, int64(off), 128<<10)
		if st != fuse.OK {
			t.Fatal(st)
		}
		if len(b) == 0 {
			break
		}
		all = append(all, b...)
	}
	if !bytes.Equal(all, data) {
		t.Fatal("sequential read differs")
	}
}

// Without a staging dir nothing can be written; the rest of the writes never work.
func TestUnsupportedWritesFailWithEROFS(t *testing.T) {
	r := newRig(t, Options{}, segSize)
	r.upload(t, "d/f", random(100, 4))
	k := r.kern(t)
	d, _ := k.walk("d")
	f, _ := k.walk("d/f")
	check := func(what string, st fuse.Status) {
		t.Helper()
		if st != fuse.Status(syscall.EROFS) {
			t.Errorf("%s: got %v, want EROFS", what, st)
		}
	}
	for _, fl := range []uint32{syscall.O_WRONLY, syscall.O_RDWR, syscall.O_RDWR | syscall.O_APPEND, syscall.O_RDONLY | syscall.O_TRUNC} {
		_, st := k.open(f.NodeId, fl)
		check(fmt.Sprintf("open flags %#x", fl), st)
	}
	var e fuse.EntryOut
	check("create", k.raw.Create(nil, &fuse.CreateIn{InHeader: hdr(d.NodeId), Flags: syscall.O_CREAT | syscall.O_WRONLY, Mode: 0o644}, "n", &fuse.CreateOut{}))
	check("mknod", k.raw.Mknod(nil, &fuse.MknodIn{InHeader: hdr(d.NodeId), Mode: syscall.S_IFREG | 0o644}, "n", &e))
	check("symlink", k.raw.Symlink(nil, &fuse.InHeader{NodeId: d.NodeId}, "t", "l", &e))
	check("link", k.raw.Link(nil, &fuse.LinkIn{InHeader: hdr(d.NodeId), Oldnodeid: f.NodeId}, "h", &e))
	check("chmod", k.raw.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: hdr(f.NodeId), Valid: fuse.FATTR_MODE, Mode: 0o777}}, &fuse.AttrOut{}))
	check("truncate", k.raw.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: hdr(f.NodeId), Valid: fuse.FATTR_SIZE, Size: 1}}, &fuse.AttrOut{}))
	check("setxattr", k.raw.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: hdr(f.NodeId)}, "user.x", []byte("v")))
	check("removexattr", k.raw.RemoveXAttr(nil, &fuse.InHeader{NodeId: f.NodeId}, "user.x"))
	if a, st := k.walk("d/f"); st != fuse.OK || a.Size != 100 {
		t.Fatalf("%+v %v", a.Attr, st)
	}
}

// openFile returns the node id and an open handle of a file.
func (k kern) openFile(p string) (uint64, uint64) {
	k.t.Helper()
	e, st := k.walk(p)
	if st != fuse.OK {
		k.t.Fatalf("walk %s: %v", p, st)
	}
	fh, st := k.open(e.NodeId, syscall.O_RDONLY)
	if st != fuse.OK {
		k.t.Fatalf("open %s: %v", p, st)
	}
	return e.NodeId, fh
}

func (k kern) mustRead(id, fh uint64, off int64, n int, data []byte) {
	k.t.Helper()
	got, st := k.read(id, fh, off, n)
	want := data[min(off, int64(len(data))):min(off+int64(n), int64(len(data)))]
	if st != fuse.OK || !bytes.Equal(got, want) {
		k.t.Fatalf("read %d+%d: status %v, %d bytes, want %d (or differs)", off, n, st, len(got), len(want))
	}
}

func TestDeleteWhileReadIsOpen(t *testing.T) {
	r := newRig(t, Options{UID: 7}, segSize)
	size := 9*segSize + 11
	data := random(size, 21)
	r.upload(t, "movies/f.bin", data)
	r.upload(t, "movies/other", random(10, 22))
	msgs := r.ch.Messages()
	k := r.kern(t)

	id, fh := k.openFile("movies/f.bin")
	k.mustRead(id, fh, 0, 100, data) // the reader is mid-file; most blocks are not cached yet

	if n, err := fsops.Remove(bg, r.db, "movies/f.bin"); err != nil || n != 10 {
		t.Fatalf("remove: %d %v", n, err)
	}
	// Gone from the mount at once...
	if _, st := k.walk("movies/f.bin"); st != fuse.ENOENT {
		t.Fatalf("still visible: %v", st)
	}
	m, _ := k.walk("movies")
	if ents, _ := k.readdir(m.NodeId); len(ents) != 1 || ents[0].Name != "other" {
		t.Fatalf("%v", ents)
	}
	// ...a new open fails, but the open handle keeps working, fstat included.
	if _, st := k.open(id, syscall.O_RDONLY); st != fuse.ENOENT {
		t.Fatalf("new open of a deleted file: %v", st)
	}
	var at fuse.AttrOut
	if st := k.raw.GetAttr(nil, &fuse.GetAttrIn{InHeader: hdr(id), Fh_: fh, Flags_: fuse.FUSE_GETATTR_FH}, &at); st != fuse.OK || at.Size != uint64(size) {
		t.Fatalf("fstat: %v size %d", st, at.Size)
	}

	// The background delete runs while the file is open and leaves its messages.
	pg := &fsops.Purger{DB: r.db, Pool: r.env.P, ChannelID: -1001, InUse: r.fs.Src.InUse}
	if n, err := pg.Once(bg); n != 0 || err != nil || r.ch.Messages() != msgs {
		t.Fatalf("purged %d (%v) under an open file; %d of %d messages left", n, err, r.ch.Messages(), msgs)
	}
	// So the rest of the file reads back intact, wherever it is.
	rng := rand.New(rand.NewPCG(1, 2))
	for range 60 {
		off := int64(rng.IntN(size))
		k.mustRead(id, fh, off, rng.IntN(3*segSize)+1, data)
	}
	k.mustRead(id, fh, 0, size, data)

	// Closing the file lets the delete finish.
	k.raw.Release(nil, &fuse.ReleaseIn{InHeader: hdr(id), Fh: fh})
	if n, err := pg.Once(bg); n != 10 || err != nil || r.ch.Messages() != msgs-10 {
		t.Fatalf("after close: purged %d (%v), %d messages", n, err, r.ch.Messages())
	}
	if ts, _ := r.db.Tombstones(bg, 10); len(ts) != 0 {
		t.Fatalf("%d tombstones", len(ts))
	}
	if r.fs.Src.InUse(1) {
		t.Fatal("pins leaked")
	}
}

func TestRenameWhileReadIsOpen(t *testing.T) {
	r := newRig(t, Options{}, segSize)
	size := 6*segSize + 3
	data := random(size, 31)
	r.upload(t, "a/f", data)
	if err := fsops.Mkdir(bg, r.db, "b"); err != nil {
		t.Fatal(err)
	}
	k := r.kern(t)
	id, fh := k.openFile("a/f")
	k.mustRead(id, fh, 10, 50, data)

	if err := fsops.Move(bg, r.db, "a/f", "b/renamed"); err != nil {
		t.Fatal(err)
	}
	if _, st := k.walk("a/f"); st != fuse.ENOENT {
		t.Fatalf("old name: %v", st)
	}
	if e, st := k.walk("b/renamed"); st != fuse.OK || e.Size != uint64(size) {
		t.Fatalf("new name: %v %+v", st, e.Attr)
	}
	k.mustRead(id, fh, 0, size, data) // the open handle is unaffected
	// A fresh open under the new name reads the same bytes.
	id2, fh2 := k.openFile("b/renamed")
	k.mustRead(id2, fh2, int64(segSize)-5, 20, data)
	k.raw.Release(nil, &fuse.ReleaseIn{InHeader: hdr(id), Fh: fh})
	k.raw.Release(nil, &fuse.ReleaseIn{InHeader: hdr(id2), Fh: fh2})
}

func TestOpenWarmsAndSecondOpenNeedsNoNetwork(t *testing.T) {
	r := newRig(t, Options{}, segSize)
	size := 6*segSize + 5 // far less than the 16 MiB pinned at each end: the whole file gets pinned
	data := random(size, 51)
	r.upload(t, "f", data)
	ino, _ := r.db.Lookup(bg, meta.RootID, "f")
	segs, _ := r.db.Segments(bg, ino.ID)
	allPinned := func() bool {
		for _, sg := range segs {
			for b := int64(0); b*block < sg.Size; b++ {
				if !r.ca.Pinned(cache.Key{Chan: sg.ChannelID, Seg: sg.MessageID, Block: b}) {
					return false
				}
			}
		}
		return true
	}
	k := r.kern(t)
	id, fh := k.openFile("f")
	for i := 0; !allPinned(); i++ { // the first open fetches and pins the head and tail
		if i > 2000 {
			t.Fatal("head and tail were not pinned")
		}
		time.Sleep(5 * time.Millisecond)
	}
	k.mustRead(id, fh, 0, size, data)
	k.raw.Release(nil, &fuse.ReleaseIn{InHeader: hdr(id), Fh: fh})

	time.Sleep(50 * time.Millisecond) // nothing of the first open is still running
	before := r.bot.reads.Load()
	id, fh = k.openFile("f")
	k.mustRead(id, fh, 0, size, data)
	k.mustRead(id, fh, int64(size)-100, 100, data)
	k.raw.Release(nil, &fuse.ReleaseIn{InHeader: hdr(id), Fh: fh})
	time.Sleep(50 * time.Millisecond)
	if n := r.bot.reads.Load() - before; n != 0 {
		t.Fatalf("second open made %d network reads", n)
	}
	if st := r.ca.Stats(); st.PinnedBytes != int64(size) || st.MemHits+st.DiskHits == 0 {
		t.Fatalf("%+v", st)
	}
}

func TestOpenRacingDelete(t *testing.T) {
	// Delete lands between the database read and the pin: the open must fail
	// cleanly (ENOENT), and must not leave a pin behind.
	r := newRig(t, Options{}, segSize)
	r.upload(t, "f", random(2*segSize, 41))
	k := r.kern(t)
	e, _ := k.walk("f")
	if _, err := fsops.Remove(bg, r.db, "f"); err != nil {
		t.Fatal(err)
	}
	if _, st := k.open(e.NodeId, syscall.O_RDONLY); st != fuse.ENOENT {
		t.Fatalf("%v", st)
	}
	pg := &fsops.Purger{DB: r.db, Pool: r.env.P, ChannelID: -1001, InUse: r.fs.Src.InUse}
	if n, _ := pg.Once(bg); n != 2 {
		t.Fatalf("purged %d, want 2: a failed open leaked a pin", n)
	}
}

// The tests below need a working FUSE mount; they skip where there is none.

func TestMountedFileTree(t *testing.T) {
	r := newRig(t, Options{}, segSize)
	data := random(7*segSize+9, 6)
	r.upload(t, "a/b/c.bin", data)
	dir := r.mount(t)
	got, err := os.ReadFile(filepath.Join(dir, "a/b/c.bin"))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("read: %v", err)
	}
	if _, err := os.Create(filepath.Join(dir, "new")); !errors.Is(err, syscall.EROFS) { // this rig has no staging dir
		t.Fatalf("create: %v", err)
	}
	var sf syscall.Statfs_t
	if err := syscall.Statfs(dir, &sf); err != nil || uint64(sf.Blocks)*uint64(sf.Bsize) < 1<<49 {
		t.Fatalf("statfs %+v %v", sf, err)
	}
}

func TestFFprobeOnMountedVideo(t *testing.T) {
	ffmpeg, err1 := exec.LookPath("ffmpeg")
	ffprobe, err2 := exec.LookPath("ffprobe")
	if err1 != nil || err2 != nil {
		t.Skip("ffmpeg/ffprobe not installed")
	}
	video := filepath.Join(t.TempDir(), "v.mp4")
	out, err := exec.Command(ffmpeg, "-v", "error", "-f", "lavfi", "-i", "testsrc=duration=3:size=320x240:rate=25",
		"-f", "lavfi", "-i", "sine=duration=3", "-c:v", "mpeg4", "-c:a", "aac", "-shortest", video).CombinedOutput()
	if err != nil {
		t.Skipf("ffmpeg failed: %v %s", err, out)
	}
	data, _ := os.ReadFile(video)
	r := newRig(t, Options{}, 64<<10) // many small segments
	r.upload(t, "videos/v.mp4", data)
	dir := r.mount(t)

	out, err = exec.Command(ffprobe, "-v", "error", "-count_frames", "-show_entries", "stream=codec_name,nb_read_frames",
		"-show_entries", "format=duration,size", "-of", "default=nw=1", filepath.Join(dir, "videos/v.mp4")).CombinedOutput()
	if err != nil {
		t.Fatalf("ffprobe: %v\n%s", err, out)
	}
	s := string(out)
	for _, want := range []string{"codec_name=mpeg4", "codec_name=aac", "nb_read_frames=75", "duration=3."} {
		if !strings.Contains(s, want) {
			t.Fatalf("ffprobe output lacks %q:\n%s", want, s)
		}
	}
	t.Logf("ffprobe read %d bytes in %d segments via the mount", len(data), (len(data)+64<<10-1)/(64<<10))
}

func TestParseOptions(t *testing.T) {
	o, err := ParseOptions([]string{"allow_other,uid=1000", "gid=100", "ro"}, 5, 6)
	if err != nil || !o.ReadOnly || !o.AllowOther || o.UID != 1000 || o.GID != 100 {
		t.Fatalf("%+v %v", o, err)
	}
	if o, err = ParseOptions(nil, 5, 6); err != nil || o.AllowOther || o.UID != 5 || o.GID != 6 {
		t.Fatalf("%+v %v", o, err)
	}
	for _, bad := range []string{"sync", "uid=abc", "uid", "nosuid"} {
		if _, err := ParseOptions([]string{bad}, 0, 0); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	_ = config.DefaultVirtualSize
}
