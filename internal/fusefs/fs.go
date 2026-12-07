// Package fusefs is the FUSE view of the metadata DB: it reads files from
// Telegram and takes new files and directory changes (see write.go). Directory
// listings, lookups, attributes and statfs come from SQLite only; file bytes
// come from the reader (cache, then pool). Nothing here talks to Telegram.
package fusefs

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/pnzxr/tgfuse/internal/config"
	"github.com/pnzxr/tgfuse/internal/engine/reader"
	"github.com/pnzxr/tgfuse/internal/meta"
)

// ttl is how long the kernel may cache entries and attributes. Short, since
// `tgfuse upload` in another process adds files while the mount is up.
const ttl = 2 * time.Second

const blockSize = 4096 // statfs unit

// Options are the mount options from -o.
type Options struct {
	AllowOther bool
	ReadOnly   bool // -o ro: the kernel refuses every write
	UID, GID   uint32
}

// ParseOptions reads -o style options: allow_other, uid=N, gid=N, ro, rw
// (the default). Anything else is an error.
func ParseOptions(opts []string, defUID, defGID uint32) (Options, error) {
	o := Options{UID: defUID, GID: defGID}
	for _, group := range opts {
		for _, opt := range strings.Split(group, ",") {
			opt = strings.TrimSpace(opt)
			key, val, hasVal := strings.Cut(opt, "=")
			switch {
			case opt == "":
			case opt == "allow_other":
				o.AllowOther = true
			case opt == "ro":
				o.ReadOnly = true
			case opt == "rw":
			case (key == "uid" || key == "gid") && hasVal:
				n, err := strconv.ParseUint(val, 10, 32)
				if err != nil {
					return o, fmt.Errorf("-o %s: not a number: %q", key, val)
				}
				if key == "uid" {
					o.UID = uint32(n)
				} else {
					o.GID = uint32(n)
				}
			default:
				return o, fmt.Errorf("unsupported mount option %q (supported: allow_other, uid=N, gid=N, ro, rw)", opt)
			}
		}
	}
	return o, nil
}

// FS holds what every node needs.
type FS struct {
	DB  *meta.DB
	Src *reader.Source
	Opt Options
	// ChannelID is the channel the transports are bound to; files stored in
	// another channel are refused at open.
	ChannelID int64

	// Stage is the directory where files written through the mount wait for
	// their upload, and Upload stores one of them as name inside directory
	// parent. Logf, if set, reports finished and failed uploads; Ctx stops them.
	// Without Stage and Upload the mount cannot create files.
	Stage  string
	Upload func(ctx context.Context, local string, parent int64, name string) error
	Logf   func(format string, args ...any)
	Ctx    context.Context

	wmu   sync.Mutex
	names map[stageKey]struct{} // names being written or uploaded
	seq   atomic.Uint64
	upMu  sync.Mutex // one staged upload at a time
	wg    sync.WaitGroup
}

// build is the node tree and options shared by Mount and the tests.
func (f *FS) build() (*node, *fs.Options) {
	t := ttl
	return &node{fsys: f, id: meta.RootID}, &fs.Options{
		MountOptions: fuse.MountOptions{
			AllowOther: f.Opt.AllowOther,
			FsName:     "tgfuse",
			Name:       "tgfuse",
			MaxWrite:   1 << 20,
			Options:    mountOpts(f.Opt.ReadOnly),
		},
		EntryTimeout: &t, AttrTimeout: &t, NegativeTimeout: &t,
		UID: f.Opt.UID, GID: f.Opt.GID,
	}
}

// Mount mounts the filesystem on dir and returns the running server.
func Mount(dir string, f *FS) (*fuse.Server, error) {
	root, opts := f.build()
	return fs.Mount(dir, root, opts)
}

// node is one inode; all state lives in SQLite, so it holds only the id.
type node struct {
	fs.Inode
	fsys  *FS
	id    int64
	stage *staged // set for a file still being written through the mount
}

var (
	_ fs.NodeLookuper      = (*node)(nil)
	_ fs.NodeGetattrer     = (*node)(nil)
	_ fs.NodeReaddirer     = (*node)(nil)
	_ fs.NodeOpendirer     = (*node)(nil)
	_ fs.NodeStatfser      = (*node)(nil)
	_ fs.NodeOpener        = (*node)(nil)
	_ fs.NodeSetattrer     = (*node)(nil)
	_ fs.NodeCreater       = (*node)(nil)
	_ fs.NodeMkdirer       = (*node)(nil)
	_ fs.NodeMknoder       = (*node)(nil)
	_ fs.NodeUnlinker      = (*node)(nil)
	_ fs.NodeRmdirer       = (*node)(nil)
	_ fs.NodeRenamer       = (*node)(nil)
	_ fs.NodeSymlinker     = (*node)(nil)
	_ fs.NodeLinker        = (*node)(nil)
	_ fs.NodeSetxattrer    = (*node)(nil)
	_ fs.NodeRemovexattrer = (*node)(nil)
)

func errno(err error) syscall.Errno {
	switch {
	case err == nil:
		return 0
	case errors.Is(err, meta.ErrNotFound):
		return syscall.ENOENT
	case errors.Is(err, meta.ErrExists):
		return syscall.EEXIST
	case errors.Is(err, meta.ErrNotEmpty):
		return syscall.ENOTEMPTY
	case errors.Is(err, meta.ErrNotDir):
		return syscall.ENOTDIR
	case errors.Is(err, meta.ErrInvalid):
		return syscall.EINVAL
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return syscall.EINTR
	}
	var en syscall.Errno
	if errors.As(err, &en) {
		return en // e.g. ENOSPC from the staging disk
	}
	return syscall.EIO
}

func (f *FS) fillAttr(a *fuse.Attr, n meta.Inode) {
	a.Ino = uint64(n.ID)
	a.Owner = fuse.Owner{Uid: f.Opt.UID, Gid: f.Opt.GID}
	a.Blksize = blockSize
	if n.IsDir {
		a.Mode, a.Nlink = syscall.S_IFDIR|0o755, 2
	} else {
		a.Mode, a.Nlink = syscall.S_IFREG|0o444, 1
		a.Size = uint64(n.Size)
		a.Blocks = uint64((n.Size + 511) / 512)
	}
	t := time.Unix(0, n.MtimeNS)
	a.SetTimes(&t, &t, &t)
}

func (n *node) Getattr(ctx context.Context, f fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if n.stage != nil {
		n.fsys.stagedAttr(&out.Attr, n.stage)
		out.SetTimeout(ttl)
		return 0
	}
	if h, ok := f.(*handle); ok { // fstat on an open file works even after it was deleted or renamed
		n.fsys.fillAttr(&out.Attr, h.ino)
		out.SetTimeout(ttl)
		return 0
	}
	ino, err := n.fsys.DB.Get(ctx, n.id)
	if err != nil {
		return errno(err)
	}
	n.fsys.fillAttr(&out.Attr, ino)
	out.SetTimeout(ttl)
	return 0
}

func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	ino, err := n.fsys.DB.Lookup(ctx, n.id, name)
	if err != nil {
		return nil, errno(err)
	}
	return n.entry(ctx, ino, out), 0
}

func (n *node) Opendir(ctx context.Context) syscall.Errno {
	ino, err := n.fsys.DB.Get(ctx, n.id)
	if err != nil {
		return errno(err)
	}
	if !ino.IsDir {
		return syscall.ENOTDIR
	}
	return 0
}

func (n *node) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	kids, err := n.fsys.DB.List(ctx, n.id)
	if err != nil {
		return nil, errno(err)
	}
	list := make([]fuse.DirEntry, len(kids))
	for i, k := range kids {
		mode := uint32(syscall.S_IFREG)
		if k.IsDir {
			mode = syscall.S_IFDIR
		}
		list[i] = fuse.DirEntry{Name: k.Name, Ino: uint64(k.ID), Mode: mode}
	}
	return fs.NewListDirStream(list), 0
}

// Statfs reports a large virtual drive with the real number of bytes used.
func (n *node) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	used, err := n.fsys.DB.UsedBytes(ctx)
	if err != nil {
		return errno(err)
	}
	fillStatfs(out, config.DefaultVirtualSize, used)
	return 0
}

func fillStatfs(out *fuse.StatfsOut, virtual, used int64) {
	total := uint64(virtual / blockSize)
	usedBlocks := min(uint64((used+blockSize-1)/blockSize), total)
	out.Bsize, out.Frsize = blockSize, blockSize
	out.Blocks = total
	out.Bfree = total - usedBlocks
	out.Bavail = out.Bfree
	out.Files = 1 << 40
	out.Ffree = 1<<40 - 1
	out.NameLen = 255
}

// handle is an open file: a snapshot of its segments taken at open.
type handle struct {
	fsys *FS
	file *reader.File
	ino  meta.Inode
	// stream does the reading and the read-ahead for this open file.
	stream *reader.Stream
	once   sync.Once
}

var (
	_ fs.FileReader   = (*handle)(nil)
	_ fs.FileReleaser = (*handle)(nil)
)

func (n *node) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if n.stage != nil {
		return nil, 0, syscall.EBUSY // still being written; it can be read once it is stored
	}
	if flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_TRUNC|syscall.O_APPEND) != 0 {
		return nil, 0, syscall.EROFS
	}
	ino, err := n.fsys.DB.Get(ctx, n.id)
	if err != nil {
		return nil, 0, errno(err)
	}
	if ino.IsDir {
		return nil, 0, syscall.EISDIR
	}
	f, err := reader.OpenFile(ctx, n.fsys.DB, ino, n.fsys.ChannelID)
	if err != nil {
		return nil, 0, syscall.EIO
	}
	if err := n.fsys.Src.CheckKey(f); err != nil {
		n.fsys.logf("%s: %v", ino.Name, err)
		return nil, 0, syscall.EACCES
	}
	// Pin first, then check the file still exists: a delete that lands before
	// the check is reported as ENOENT, one that lands after finds the pin.
	n.fsys.Src.Pin(f)
	if _, err := n.fsys.DB.Get(ctx, n.id); err != nil {
		n.fsys.Src.Unpin(f)
		return nil, 0, errno(err)
	}
	n.fsys.Src.Warm(f) // pin the head and tail in the background; a no-op once they are
	return &handle{fsys: n.fsys, file: f, ino: ino, stream: n.fsys.Src.NewStream(f)}, 0, 0
}

func (h *handle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	got, err := h.stream.ReadAt(ctx, dest, off)
	if err != nil {
		return nil, errno(err)
	}
	return fuse.ReadResultData(dest[:got]), 0
}

func (h *handle) Release(context.Context) syscall.Errno {
	h.once.Do(func() {
		h.stream.Close() // cancels pending read-ahead
		h.fsys.Src.Unpin(h.file)
	})
	return 0
}

// What the mount cannot do (devices, links, xattrs) fails with EROFS.

func (n *node) Mknod(context.Context, string, uint32, uint32, *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return nil, syscall.EROFS
}
func (n *node) Symlink(context.Context, string, string, *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return nil, syscall.EROFS
}
func (n *node) Link(context.Context, fs.InodeEmbedder, string, *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return nil, syscall.EROFS
}
func (n *node) Setxattr(context.Context, string, []byte, uint32) syscall.Errno { return syscall.EROFS }
func (n *node) Removexattr(context.Context, string) syscall.Errno              { return syscall.EROFS }
