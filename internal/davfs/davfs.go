// Package davfs serves the stored files over WebDAV (no uploads: reads, rename and move, new folders, delete), for clients
// such as OpenList that cannot use the FUSE mount. Names come from SQLite
// only; file bytes come through the same reader as the mount.
package davfs

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net"
	"net/http"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/webdav"

	"github.com/pnzxr/tgfuse/internal/engine/reader"
	"github.com/pnzxr/tgfuse/internal/meta"
)

// FS is a webdav.FileSystem over the metadata database: reads, rename, new folders and delete.
type FS struct {
	DB        *meta.DB
	Src       *reader.Source
	ChannelID int64
}

// resolve walks name from the root one component at a time through SQLite,
// so there is no host path to escape from.
func (f *FS) resolve(ctx context.Context, name string) (meta.Inode, error) {
	cur, err := f.DB.Get(ctx, meta.RootID)
	if err != nil {
		return cur, err
	}
	for _, part := range strings.Split(path.Clean("/"+name), "/") {
		if part == "" {
			continue
		}
		if !cur.IsDir {
			return cur, fs.ErrNotExist
		}
		if cur, err = f.DB.Lookup(ctx, cur.ID, part); err != nil {
			if errors.Is(err, meta.ErrNotFound) {
				err = fs.ErrNotExist
			}
			return cur, err
		}
	}
	return cur, nil
}

// Mkdir makes a folder, database only (the mount's mkdir).
func (f *FS) Mkdir(ctx context.Context, name string, _ os.FileMode) error {
	name = path.Clean("/" + name)
	parent, err := f.resolve(ctx, path.Dir(name))
	if err != nil {
		return err
	}
	_, err = f.DB.CreateDir(ctx, parent.ID, path.Base(name))
	return err
}

// RemoveAll deletes a file or a folder with everything in it, like
// `tgfuse rm -r`: it leaves the listing at once and the Telegram messages are
// removed in the background.
// It only works for a DELETE request: webdav also calls it before a MOVE with
// Overwrite: T, and a move must never delete what it lands on.
func (f *FS) RemoveAll(ctx context.Context, name string) error {
	if del, _ := ctx.Value(deleting{}).(bool); !del {
		return fs.ErrPermission
	}
	ino, err := f.resolve(ctx, name)
	if err != nil {
		return err
	}
	if ino.IsDir {
		_, err = f.DB.RemoveTree(ctx, ino.ID)
	} else {
		_, err = f.DB.Remove(ctx, ino.ID)
	}
	return err
}

// Rename moves a file or folder, database only (the mount's rename). It never
// replaces: webdav only asks for a replace after RemoveAll, which is refused.
func (f *FS) Rename(ctx context.Context, oldName, newName string) error {
	src, err := f.resolve(ctx, oldName)
	if err != nil {
		return err
	}
	newName = path.Clean("/" + newName)
	parent, err := f.resolve(ctx, path.Dir(newName))
	if err != nil {
		return err
	}
	return f.DB.Rename(ctx, src.ID, parent.ID, path.Base(newName))
}

func (f *FS) Stat(ctx context.Context, name string) (os.FileInfo, error) {
	ino, err := f.resolve(ctx, name)
	if err != nil {
		return nil, err
	}
	return info{ino}, nil
}

func (f *FS) OpenFile(ctx context.Context, name string, flag int, _ os.FileMode) (webdav.File, error) {
	if flag&(os.O_WRONLY|os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_APPEND) != 0 {
		return nil, fs.ErrPermission
	}
	ino, err := f.resolve(ctx, name)
	if err != nil {
		return nil, err
	}
	if ino.IsDir {
		return &dir{fsys: f, ctx: ctx, ino: ino}, nil
	}
	rf, err := reader.OpenFile(ctx, f.DB, ino, f.ChannelID)
	if err != nil {
		return nil, err
	}
	// A listing opens every file just to stat it and must work without the
	// key; only a GET, which will read bytes, needs it (and says so up front).
	if reads, _ := ctx.Value(readsBytes{}).(bool); reads {
		if err := f.Src.CheckKey(rf); err != nil {
			return nil, fmt.Errorf("%s: %w", ino.Name, err)
		}
	}
	f.Src.Pin(rf) // keeps a file deleted while open readable; same order as the mount
	return &file{ctx: ctx, src: f.Src, rf: rf, ino: ino, st: f.Src.NewStream(rf)}, nil
}

// info is the FileInfo of an inode. It sets the content type itself: left
// unset, webdav would read the start of every listed file from Telegram.
type info struct{ ino meta.Inode }

func (i info) Name() string {
	if i.ino.ID == meta.RootID {
		return "/"
	}
	return i.ino.Name
}
func (i info) Size() int64 { return i.ino.Size }
func (i info) Mode() os.FileMode {
	if i.ino.IsDir {
		return os.ModeDir | 0o555
	}
	return 0o444
}
func (i info) ModTime() time.Time { return time.Unix(0, i.ino.MtimeNS) }
func (i info) IsDir() bool        { return i.ino.IsDir }
func (i info) Sys() any           { return nil }
func (i info) ContentType(context.Context) (string, error) {
	if i.ino.IsDir {
		return "httpd/unix-directory", nil
	}
	if t := mime.TypeByExtension(path.Ext(i.ino.Name)); t != "" {
		return t, nil
	}
	return "application/octet-stream", nil
}

type dir struct {
	fsys *FS
	ctx  context.Context
	ino  meta.Inode
	kids []os.FileInfo
	read bool
}

func (d *dir) Close() error                   { return nil }
func (d *dir) Read([]byte) (int, error)       { return 0, fs.ErrInvalid }
func (d *dir) Write([]byte) (int, error)      { return 0, fs.ErrPermission }
func (d *dir) Seek(int64, int) (int64, error) { return 0, fs.ErrInvalid }
func (d *dir) Stat() (os.FileInfo, error)     { return info{d.ino}, nil }
func (d *dir) Readdir(count int) ([]os.FileInfo, error) {
	if !d.read {
		list, err := d.fsys.DB.List(d.ctx, d.ino.ID)
		if err != nil {
			return nil, err
		}
		for _, k := range list {
			d.kids = append(d.kids, info{k})
		}
		d.read = true
	}
	if count <= 0 {
		out := d.kids
		d.kids = nil
		return out, nil
	}
	if len(d.kids) == 0 {
		return nil, io.EOF
	}
	n := min(count, len(d.kids))
	out := d.kids[:n]
	d.kids = d.kids[n:]
	return out, nil
}

type file struct {
	ctx  context.Context
	src  *reader.Source
	rf   *reader.File
	ino  meta.Inode
	st   *reader.Stream
	pos  int64
	once sync.Once // Close
	warm sync.Once // first Read
}

func (f *file) Write([]byte) (int, error)          { return 0, fs.ErrPermission }
func (f *file) Readdir(int) ([]os.FileInfo, error) { return nil, fs.ErrInvalid }
func (f *file) Stat() (os.FileInfo, error)         { return info{f.ino}, nil }

func (f *file) Close() error {
	f.once.Do(func() {
		f.st.Close() // cancels pending read-ahead
		f.src.Unpin(f.rf)
	})
	return nil
}

func (f *file) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	// Not at open: PROPFIND opens every listed file just to stat it, and a
	// listing must never reach Telegram.
	f.warm.Do(func() { f.src.Warm(f.rf) })
	n, err := f.st.ReadAt(f.ctx, p, f.pos)
	f.pos += int64(n)
	if err == nil && n == 0 {
		err = io.EOF
	}
	return n, err
}

func (f *file) Seek(off int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		off += f.pos
	case io.SeekEnd:
		off += f.ino.Size
	default:
		return 0, fs.ErrInvalid
	}
	if off < 0 {
		return 0, fs.ErrInvalid
	}
	f.pos = off
	return off, nil
}

// Access says who may talk to the server.
type Access struct {
	Loopback       bool   // bound to this machine only: also checks the peer and Host
	User, Password string // both empty = no login
}

// deleting marks the context of a DELETE request.
type deleting struct{}

// readsBytes marks a request context whose handler will read file contents.
type readsBytes struct{}

// Handler is the WebDAV server behind Guard. Only GET, HEAD, OPTIONS, PROPFIND,
// MOVE, MKCOL and DELETE get through: no file can be uploaded, changed or locked.
func Handler(f *FS, a Access) http.Handler {
	return Guard(listing(f, &webdav.Handler{FileSystem: f, LockSystem: webdav.NewMemLS()}), a)
}

// maxBody caps a request body; a PROPFIND is a few hundred bytes.
const maxBody = 64 << 10

// failDelay is how long a wrong login holds the single failure lock, so a
// guesser gets about one try a second however many connections it opens.
var failDelay = time.Second

// maxFailQueue is how many failed logins may wait their turn; more are turned
// away at once, so a flood cannot pile up goroutines and connections.
const maxFailQueue = 8

// Guard lets a request through only if it is a read, MOVE, MKCOL or DELETE and, on a loopback
// server, comes from this machine and was addressed to a loopback name (that
// stops DNS rebinding, where a web page makes the browser reach the server
// under another name). With a login set, every request needs it.
func Guard(next http.Handler, a Access) http.Handler {
	var failMu sync.Mutex
	failQ := make(chan struct{}, maxFailQueue)
	// Compare hashes so the comparison time does not depend on the length.
	wantU, wantP := sha256.Sum256([]byte(a.User)), sha256.Sum256([]byte(a.Password))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if a.Loopback {
			ip, _, err := net.SplitHostPort(r.RemoteAddr)
			if err != nil || !net.ParseIP(ip).IsLoopback() || !loopbackHost(r.Host) {
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			}
		}
		if a.User != "" {
			u, p, ok := r.BasicAuth()
			gotU, gotP := sha256.Sum256([]byte(u)), sha256.Sum256([]byte(p))
			// Both compares always run; & not &&.
			if !ok || subtle.ConstantTimeCompare(gotU[:], wantU[:])&subtle.ConstantTimeCompare(gotP[:], wantP[:]) != 1 {
				select {
				case failQ <- struct{}{}:
				default:
					http.Error(w, "too many failed logins", http.StatusTooManyRequests)
					return
				}
				failMu.Lock()
				select {
				case <-time.After(failDelay):
				case <-r.Context().Done():
				}
				failMu.Unlock()
				<-failQ
				w.Header().Set("WWW-Authenticate", `Basic realm="tgfuse", charset="UTF-8"`)
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		switch r.Method {
		case http.MethodGet, http.MethodHead, http.MethodOptions, "MOVE", "MKCOL", http.MethodDelete:
		case "PROPFIND":
			// The default depth is infinity, a walk of the whole library.
			if d := r.Header.Get("Depth"); d != "0" && d != "1" {
				http.Error(w, "Depth must be 0 or 1", http.StatusForbidden)
				return
			}
		default:
			w.Header().Set("Allow", "OPTIONS, GET, HEAD, PROPFIND, MOVE, MKCOL, DELETE")
			http.Error(w, "method not supported", http.StatusMethodNotAllowed)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		ctx := context.WithValue(r.Context(), readsBytes{}, r.Method == http.MethodGet)
		r = r.WithContext(context.WithValue(ctx, deleting{}, r.Method == http.MethodDelete))
		next.ServeHTTP(w, r)
	})
}

func loopbackHost(hostport string) bool {
	h, _, err := net.SplitHostPort(hostport)
	if err != nil {
		return false
	}
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}
