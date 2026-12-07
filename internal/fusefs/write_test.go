package fusefs

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/pnzxr/tgfuse/internal/transfer"
)

// writable makes the rig accept new files, staged in a temp dir.
func (r *rig) writable(t *testing.T) string {
	t.Helper()
	r.fs.Stage = filepath.Join(t.TempDir(), "staging")
	r.fs.Ctx = bg
	r.fs.Upload = func(ctx context.Context, local string, parent int64, name string) error {
		return transfer.UploadAt(ctx, r.env, local, parent, name)
	}
	return r.fs.Stage
}

// put writes data to a new file name in directory parent the way cp does.
func (k kern) put(parent uint64, name string, data []byte) fuse.Status {
	var out fuse.CreateOut
	if st := k.raw.Create(nil, &fuse.CreateIn{InHeader: hdr(parent), Flags: syscall.O_WRONLY | syscall.O_CREAT, Mode: 0o644}, name, &out); st != fuse.OK {
		return st
	}
	h := hdr(out.NodeId)
	for off := 0; off < len(data) || off == 0 && len(data) == 0; off += 1000 {
		end := min(off+1000, len(data))
		if end > off {
			if _, st := k.raw.Write(nil, &fuse.WriteIn{InHeader: h, Fh: out.Fh, Offset: uint64(off), Size: uint32(end - off)}, data[off:end]); st != fuse.OK {
				return st
			}
		}
		if len(data) == 0 {
			break
		}
	}
	var a fuse.AttrOut
	if st := k.raw.GetAttr(nil, &fuse.GetAttrIn{InHeader: h}, &a); st != fuse.OK || a.Size != uint64(len(data)) {
		k.t.Fatalf("getattr while writing: %v size %d, want %d", st, a.Size, len(data))
	}
	k.raw.Release(nil, &fuse.ReleaseIn{InHeader: h, Fh: out.Fh})
	return fuse.OK
}

func TestCopyInIsStagedThenUploaded(t *testing.T) {
	r := newRig(t, Options{}, segSize)
	stage := r.writable(t)
	k := r.kern(t)
	data := random(5*segSize/2, 9) // three segments
	if st := k.put(1, "new.bin", data); st != fuse.OK {
		t.Fatal(st)
	}
	r.fs.Wait()
	e, st := k.walk("new.bin")
	if st != fuse.OK || e.Size != uint64(len(data)) {
		t.Fatalf("after upload: %v %+v", st, e.Attr)
	}
	id, fh := k.openFile("new.bin")
	k.mustRead(id, fh, 0, len(data), data)
	if left, _ := os.ReadDir(stage); len(left) != 0 {
		t.Fatalf("staging not cleaned: %v", left)
	}
	if st := k.put(1, "new.bin", data); st != fuse.Status(syscall.EEXIST) { // never replaces
		t.Fatalf("second create: %v", st)
	}
	if st := k.put(1, "empty", nil); st != fuse.OK {
		t.Fatal(st)
	}
	r.fs.Wait()
	if e, st := k.walk("empty"); st != fuse.OK || e.Size != 0 {
		t.Fatalf("empty file: %v %+v", st, e.Attr)
	}
}

func TestDirectoryOpsThroughTheMount(t *testing.T) {
	r := newRig(t, Options{}, segSize)
	k := r.kern(t)
	var e fuse.EntryOut
	if st := k.raw.Mkdir(nil, &fuse.MkdirIn{InHeader: hdr(1), Mode: 0o755}, "a", &e); st != fuse.OK {
		t.Fatal(st)
	}
	if st := k.raw.Mkdir(nil, &fuse.MkdirIn{InHeader: hdr(1), Mode: 0o755}, "a", &e); st != fuse.Status(syscall.EEXIST) {
		t.Fatalf("mkdir twice: %v", st)
	}
	r.upload(t, "a/f", random(100, 1))
	k = r.kern(t)
	a, _ := k.walk("a")

	if st := k.raw.Rmdir(nil, &fuse.InHeader{NodeId: 1}, "a"); st != fuse.Status(syscall.ENOTEMPTY) {
		t.Fatalf("rmdir non-empty: %v", st)
	}
	if st := k.raw.Unlink(nil, &fuse.InHeader{NodeId: 1}, "a"); st != fuse.Status(syscall.EISDIR) {
		t.Fatalf("unlink dir: %v", st)
	}
	if st := k.raw.Rmdir(nil, &fuse.InHeader{NodeId: a.NodeId}, "f"); st != fuse.Status(syscall.ENOTDIR) {
		t.Fatalf("rmdir file: %v", st)
	}
	if st := k.raw.Mkdir(nil, &fuse.MkdirIn{InHeader: hdr(1), Mode: 0o755}, "b", &e); st != fuse.OK {
		t.Fatal(st)
	}
	// mv a/f b/g, then onto an existing name
	if st := k.raw.Rename(nil, &fuse.RenameIn{InHeader: hdr(a.NodeId), Newdir: e.NodeId}, "f", "g"); st != fuse.OK {
		t.Fatal(st)
	}
	if _, st := k.walk("a/f"); st != fuse.ENOENT {
		t.Fatalf("old name: %v", st)
	}
	if g, st := k.walk("b/g"); st != fuse.OK || g.Size != 100 {
		t.Fatalf("new name: %v %+v", st, g.Attr)
	}
	r.upload(t, "a/h", random(10, 2))
	if st := k.raw.Rename(nil, &fuse.RenameIn{InHeader: hdr(a.NodeId), Newdir: e.NodeId}, "h", "g"); st != fuse.Status(syscall.EEXIST) {
		t.Fatalf("rename onto existing: %v", st)
	}
	// rm file queues its messages; rmdir the empty dir
	if st := k.raw.Unlink(nil, &fuse.InHeader{NodeId: e.NodeId}, "g"); st != fuse.OK {
		t.Fatal(st)
	}
	if ts, _ := r.db.Tombstones(bg, 10); len(ts) != 1 {
		t.Fatalf("tombstones %v", ts)
	}
	if st := k.raw.Unlink(nil, &fuse.InHeader{NodeId: a.NodeId}, "h"); st != fuse.OK {
		t.Fatal(st)
	}
	if st := k.raw.Rmdir(nil, &fuse.InHeader{NodeId: 1}, "a"); st != fuse.OK {
		t.Fatal(st)
	}
	if _, st := k.walk("a"); st != fuse.ENOENT {
		t.Fatalf("removed dir: %v", st)
	}
}

func TestRecoverResumesStagedUploads(t *testing.T) {
	r := newRig(t, Options{}, segSize)
	stage := r.writable(t)
	data := random(2500, 3)
	if err := os.MkdirAll(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(dest{Parent: 1, Name: "kept.bin"})
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.WriteFile(filepath.Join(stage, "w-1.data"), data, 0o600))
	must(os.WriteFile(filepath.Join(stage, "w-1.dest"), b, 0o600))
	must(os.WriteFile(filepath.Join(stage, "w-2.data"), []byte("never closed"), 0o600))
	must(r.fs.Recover())
	r.fs.Wait()
	k := r.kern(t)
	id, fh := k.openFile("kept.bin")
	k.mustRead(id, fh, 0, len(data), data)
	if left, _ := os.ReadDir(stage); len(left) != 0 {
		t.Fatalf("staging not cleaned: %v", left)
	}
}

// A staged file whose name was taken meanwhile is set aside, not retried at
// every mount and not deleted.
func TestUnstorableStagedFileIsKeptApart(t *testing.T) {
	r := newRig(t, Options{}, segSize)
	stage := r.writable(t)
	r.upload(t, "taken", random(500, 1))
	if err := os.MkdirAll(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(dest{Parent: 1, Name: "taken"})
	mine := random(900, 2)
	os.WriteFile(filepath.Join(stage, "w-1.data"), mine, 0o600)
	os.WriteFile(filepath.Join(stage, "w-1.dest"), b, 0o600)
	if err := r.fs.Recover(); err != nil {
		t.Fatal(err)
	}
	r.fs.Wait()
	if left, _ := os.ReadDir(stage); len(left) != 1 || left[0].Name() != RejectedDir {
		t.Fatalf("staging holds %v, want only %s", left, RejectedDir)
	}
	got, err := os.ReadFile(filepath.Join(stage, RejectedDir, "w-1.data"))
	if err != nil || string(got) != string(mine) {
		t.Fatalf("the written data was not kept: %v", err)
	}
	if err := r.fs.Recover(); err != nil || r.fs.Pending() != 0 {
		t.Fatalf("it is retried: %v, pending %d", err, r.fs.Pending())
	}
}

// Files written through the mount are stored encrypted when a key is set, read
// back transparently, and refuse to open without the key.
func TestEncryptedThroughTheMount(t *testing.T) {
	r := newRig(t, Options{}, segSize)
	r.writable(t)
	key := bytes.Repeat([]byte{4}, 32)
	r.env.Key = key
	r.fs.Src.SetKey(key)
	k := r.kern(t)
	data := random(5*segSize/2, 11)
	if st := k.put(1, "enc.bin", data); st != fuse.OK {
		t.Fatal(st)
	}
	r.fs.Wait()
	if n, _ := r.db.Lookup(bg, 1, "enc.bin"); !n.Encrypted() {
		t.Fatal("a file written with a key set was stored in the clear")
	}
	id, fh := k.openFile("enc.bin")
	k.mustRead(id, fh, 0, len(data), data)

	r.fs.Src.SetKey(nil)
	e, st := k.walk("enc.bin") // listing and stat never need the key
	if st != fuse.OK || e.Size != uint64(len(data)) {
		t.Fatalf("stat without the key: %v", st)
	}
	if _, st := k.open(e.NodeId, 0); st != fuse.Status(syscall.EACCES) {
		t.Fatalf("open without the key: %v, want EACCES", st)
	}
}
