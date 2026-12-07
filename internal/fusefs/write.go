package fusefs

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/pnzxr/tgfuse/internal/meta"
)

// Writing: bytes written through the mount go to a staging file (pwrite, so
// nothing is held in RAM). When the writer closes the file, it is uploaded in
// the background with the normal upload code and shows up in listings once all
// its segments are committed. Existing files are never changed or replaced.

type stageKey struct {
	parent int64
	name   string
}

// staged is one file being written through the mount.
type staged struct {
	data  string // staging file
	f     *os.File
	key   stageKey
	ino   uint64
	size  atomic.Int64
	mtime atomic.Int64
	once  sync.Once
}

func (s *staged) grow(end int64) {
	for {
		cur := s.size.Load()
		if end <= cur || s.size.CompareAndSwap(cur, end) {
			return
		}
	}
}

func (f *FS) stagedAttr(a *fuse.Attr, s *staged) {
	f.fillAttr(a, meta.Inode{ID: int64(s.ino), Size: s.size.Load(), MtimeNS: s.mtime.Load()})
	a.Mode = syscall.S_IFREG | 0o644
}

// dest is the sidecar that marks a staged file as complete and says where it goes.
type dest struct {
	Parent int64
	Name   string
}

func (f *FS) logf(format string, args ...any) {
	if f.Logf != nil {
		f.Logf(format, args...)
	}
}

// Pending is how many written files are not yet in Telegram.
func (f *FS) Pending() int {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	return len(f.names)
}

// Wait blocks until the background uploads have stopped (cancel Ctx first to
// stop them early; what is left is retried by Recover on the next mount).
func (f *FS) Wait() { f.wg.Wait() }

func (f *FS) reserve(k stageKey) bool {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	if f.names == nil {
		f.names = map[stageKey]struct{}{}
	}
	if _, taken := f.names[k]; taken {
		return false
	}
	f.names[k] = struct{}{}
	return true
}

func (f *FS) release(k stageKey) {
	f.wmu.Lock()
	delete(f.names, k)
	f.wmu.Unlock()
}

// Recover queues the staged files a previous mount did not finish uploading
// and deletes the ones whose writer never closed them. Call it before Mount.
func (f *FS) Recover() error {
	if f.Stage == "" {
		return nil
	}
	ents, err := os.ReadDir(f.Stage)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range ents {
		p := filepath.Join(f.Stage, e.Name())
		switch {
		case strings.HasSuffix(e.Name(), ".dest"):
			data := strings.TrimSuffix(p, ".dest") + ".data"
			var d dest
			b, err := os.ReadFile(p)
			if err == nil {
				err = json.Unmarshal(b, &d)
			}
			if _, serr := os.Stat(data); err != nil || serr != nil {
				f.logf("staged upload %s is unusable, dropping it: %v %v", p, err, serr)
				os.Remove(p)
				os.Remove(data)
				continue
			}
			k := stageKey{d.Parent, d.Name}
			if f.reserve(k) {
				f.upload(data, p, k)
			}
		case strings.HasSuffix(e.Name(), ".data"):
			if _, err := os.Stat(strings.TrimSuffix(p, ".data") + ".dest"); err != nil {
				os.Remove(p) // its writer never finished
			}
		}
	}
	return nil
}

// upload runs one staged file's upload, one at a time. On failure the staged
// file stays for the next mount.
func (f *FS) upload(data, sidecar string, k stageKey) {
	ctx := f.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		defer f.release(k)
		f.upMu.Lock()
		defer f.upMu.Unlock()
		err := f.Upload(ctx, data, k.parent, k.name)
		switch {
		case err == nil:
			os.Remove(sidecar)
			os.Remove(data)
			f.logf("stored %q", k.name)
		case ctx.Err() != nil:
			f.logf("upload of %q interrupted; it resumes at the next mount", k.name)
		case unstorable(err):
			f.reject(data, sidecar, k, err)
		default:
			f.logf("upload of %q failed, kept in %s for the next mount: %v", k.name, data, err)
		}
	}()
}

// unstorable is an error no retry can fix: the name is taken or the folder is gone.
func unstorable(err error) bool {
	return errors.Is(err, meta.ErrExists) || errors.Is(err, meta.ErrNotDir) ||
		errors.Is(err, meta.ErrNotFound) || errors.Is(err, meta.ErrInvalid)
}

// RejectedDir is the folder inside the staging directory where files that can
// never be stored are kept, out of the retry loop, for the user to rescue.
const RejectedDir = "rejected"

// reject moves a staged file that cannot be stored aside. It is not deleted: it
// holds what the user wrote.
func (f *FS) reject(data, sidecar string, k stageKey, cause error) {
	dir := filepath.Join(f.Stage, RejectedDir)
	err := os.MkdirAll(dir, 0o700)
	if err == nil {
		err = os.Rename(data, filepath.Join(dir, filepath.Base(data)))
	}
	if err == nil {
		os.Rename(sidecar, filepath.Join(dir, filepath.Base(sidecar)))
		f.logf("%q cannot be stored (%v); its data is kept in %s", k.name, cause, dir)
		return
	}
	f.logf("%q cannot be stored (%v) and could not be moved aside (%v); it stays in %s", k.name, cause, err, f.Stage)
}

// finish closes a written file and starts its upload.
func (f *FS) finish(s *staged) {
	s.once.Do(func() {
		s.f.Close()
		sidecar := strings.TrimSuffix(s.data, ".data") + ".dest"
		b, _ := json.Marshal(dest{s.key.parent, s.key.name})
		err := os.WriteFile(sidecar+".tmp", b, 0o600)
		if err == nil {
			err = os.Rename(sidecar+".tmp", sidecar)
		}
		if err != nil {
			f.logf("cannot queue %q for upload, dropping it: %v", s.key.name, err)
			os.Remove(sidecar + ".tmp")
			os.Remove(s.data)
			f.release(s.key)
			return
		}
		f.upload(s.data, sidecar, s.key)
	})
}

// writeHandle is a file being created through the mount.
type writeHandle struct {
	fsys *FS
	s    *staged
}

var (
	_ fs.FileWriter   = (*writeHandle)(nil)
	_ fs.FileReader   = (*writeHandle)(nil)
	_ fs.FileFsyncer  = (*writeHandle)(nil)
	_ fs.FileReleaser = (*writeHandle)(nil)
)

func (h *writeHandle) Write(_ context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	n, err := h.s.f.WriteAt(data, off)
	h.s.grow(off + int64(n))
	h.s.mtime.Store(time.Now().UnixNano())
	return uint32(n), errno(err)
}

func (h *writeHandle) Read(_ context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	n, err := h.s.f.ReadAt(dest, off)
	if n == 0 && err != nil && !errors.Is(err, io.EOF) {
		return nil, errno(err)
	}
	return fuse.ReadResultData(dest[:n]), 0
}

func (h *writeHandle) Fsync(context.Context, uint32) syscall.Errno { return errno(h.s.f.Sync()) }

func (h *writeHandle) Release(context.Context) syscall.Errno {
	h.fsys.finish(h.s)
	return 0
}

func (n *node) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	f := n.fsys
	if f.Upload == nil || f.Stage == "" {
		return nil, nil, 0, syscall.EROFS
	}
	if _, err := f.DB.Lookup(ctx, n.id, name); err == nil {
		return nil, nil, 0, syscall.EEXIST // never replaces
	} else if !errors.Is(err, meta.ErrNotFound) {
		return nil, nil, 0, errno(err)
	}
	k := stageKey{n.id, name}
	if !f.reserve(k) {
		return nil, nil, 0, syscall.EEXIST
	}
	if err := os.MkdirAll(f.Stage, 0o700); err != nil {
		f.release(k)
		return nil, nil, 0, errno(err)
	}
	tmp, err := os.CreateTemp(f.Stage, "w-*.data")
	if err != nil {
		f.release(k)
		return nil, nil, 0, errno(err)
	}
	s := &staged{data: tmp.Name(), f: tmp, key: k, ino: 1<<62 + f.seq.Add(1)}
	s.mtime.Store(time.Now().UnixNano())
	f.stagedAttr(&out.Attr, s)
	out.SetEntryTimeout(ttl)
	out.SetAttrTimeout(ttl)
	child := n.NewInode(ctx, &node{fsys: f, stage: s}, fs.StableAttr{Mode: syscall.S_IFREG, Ino: s.ino})
	return child, &writeHandle{f, s}, 0, 0
}

// entry fills out for ino and returns its kernel inode.
func (n *node) entry(ctx context.Context, ino meta.Inode, out *fuse.EntryOut) *fs.Inode {
	n.fsys.fillAttr(&out.Attr, ino)
	out.SetEntryTimeout(ttl)
	out.SetAttrTimeout(ttl)
	mode := uint32(syscall.S_IFREG)
	if ino.IsDir {
		mode = syscall.S_IFDIR
	}
	return n.NewInode(ctx, &node{fsys: n.fsys, id: ino.ID}, fs.StableAttr{Mode: mode, Ino: uint64(ino.ID)})
}

func (n *node) Mkdir(ctx context.Context, name string, _ uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	ino, err := n.fsys.DB.CreateDir(ctx, n.id, name)
	if err != nil {
		return nil, errno(err)
	}
	return n.entry(ctx, ino, out), 0
}

func (n *node) remove(ctx context.Context, name string, dir bool) syscall.Errno {
	ino, err := n.fsys.DB.Lookup(ctx, n.id, name)
	if err != nil {
		return errno(err)
	}
	switch {
	case ino.IsDir && !dir:
		return syscall.EISDIR
	case !ino.IsDir && dir:
		return syscall.ENOTDIR
	}
	// Messages of a file are queued and removed in the background, once no open file reads them.
	_, err = n.fsys.DB.Remove(ctx, ino.ID)
	return errno(err)
}

func (n *node) Unlink(ctx context.Context, name string) syscall.Errno {
	return n.remove(ctx, name, false)
}
func (n *node) Rmdir(ctx context.Context, name string) syscall.Errno {
	return n.remove(ctx, name, true)
}

// Rename moves a file or directory. It never replaces: an existing target is EEXIST.
func (n *node) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	np, ok := newParent.(*node)
	if !ok || flags&^1 != 0 { // 1 is RENAME_NOREPLACE, which is what we do anyway
		return syscall.EINVAL
	}
	src, err := n.fsys.DB.Lookup(ctx, n.id, name)
	if err != nil {
		return errno(err)
	}
	return errno(n.fsys.DB.Rename(ctx, src.ID, np.id, newName))
}

// Setattr only matters for files being written (truncate); everything else is EROFS.
func (n *node) Setattr(ctx context.Context, fh fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if n.stage == nil {
		return syscall.EROFS
	}
	if sz, ok := in.GetSize(); ok {
		if err := os.Truncate(n.stage.data, int64(sz)); err != nil {
			return errno(err)
		}
		n.stage.size.Store(int64(sz))
		n.stage.mtime.Store(time.Now().UnixNano())
	}
	return n.Getattr(ctx, fh, out)
}
