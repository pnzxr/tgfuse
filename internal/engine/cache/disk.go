package cache

import (
	"container/list"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/pnzxr/tgfuse/internal/config"
)

// Disk is an LRU of block files under dir/blocks, bounded by total bytes,
// plus pinned blocks that LRU eviction never touches (only DropWhere removes
// them). Pinned bytes are capped at a fraction of the limit; past that a block
// is just cached normally. A pinned file carries a "p" suffix in its name, so
// the pin survives a restart. The index lives in memory and is rebuilt from
// the files on open (LRU recency from mtimes). Every file operation tolerates
// the directory or a file vanishing: a failed read is a miss and forgets the
// entry.
type Disk struct {
	dir string

	mu          sync.Mutex
	max         int64
	pinMax      int64
	used        int64 // LRU and pinned
	pinnedBytes int64
	ll          *list.List // unpinned, front = most recently used
	m           map[Key]*list.Element
	pinned      map[Key]int64 // key -> size
}

type diskEnt struct {
	k    Key
	size int64
}

const tmpPrefix = ".tmp-"

// OpenDisk creates dir if needed and indexes the blocks already in it,
// dropping leftovers of interrupted writes. Files it does not recognise are left alone.
func OpenDisk(dir string, maxBytes int64) (*Disk, error) {
	d := &Disk{dir: dir, ll: list.New(), m: map[Key]*list.Element{}, pinned: map[Key]int64{}}
	if err := os.MkdirAll(d.blocks(), 0o700); err != nil {
		return nil, err
	}
	type found struct {
		ent    diskEnt
		pinned bool
		mt     int64
		path   string
	}
	var all []found
	filepath.WalkDir(d.blocks(), func(p string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return nil // best effort: an unreadable subdir just holds no cache
		}
		k, pinned, ok := parseName(e.Name())
		info, ierr := e.Info()
		if !ok || ierr != nil {
			// Only our own half-written temp files are ours to delete: cache_dir
			// may be a folder that holds other things.
			if strings.HasPrefix(e.Name(), tmpPrefix) {
				os.Remove(p)
			}
			return nil
		}
		all = append(all, found{diskEnt{k, info.Size()}, pinned, info.ModTime().UnixNano(), p})
		return nil
	})
	sort.Slice(all, func(i, j int) bool { return all[i].mt < all[j].mt }) // oldest first
	for _, f := range all {
		if f.pinned {
			d.pinned[f.ent.k] = f.ent.size
			d.pinnedBytes += f.ent.size
			d.used += f.ent.size
		}
	}
	for _, f := range all {
		if f.pinned {
			continue
		}
		if _, dup := d.pinned[f.ent.k]; dup { // a crash between writing the pin and removing the old file
			os.Remove(f.path)
			continue
		}
		ent := f.ent
		d.m[ent.k] = d.ll.PushFront(&ent) // newest ends up in front
		d.used += ent.size
	}
	d.SetMax(maxBytes)
	return d, nil
}

func (d *Disk) blocks() string { return filepath.Join(d.dir, "blocks") }

func name(k Key, pinned bool) string {
	s := fmt.Sprintf("%d.%d.%d", k.Chan, k.Seg, k.Block)
	if pinned {
		s += "p"
	}
	return s
}

func parseName(s string) (Key, bool, bool) {
	pinned := strings.HasSuffix(s, "p")
	f := strings.Split(strings.TrimSuffix(s, "p"), ".")
	if len(f) != 3 {
		return Key{}, false, false
	}
	ch, err0 := strconv.ParseInt(f[0], 10, 64)
	seg, err1 := strconv.ParseInt(f[1], 10, 64)
	blk, err2 := strconv.ParseInt(f[2], 10, 64)
	k := Key{Chan: ch, Seg: seg, Block: blk}
	return k, pinned, err0 == nil && err1 == nil && err2 == nil && seg >= 0 && blk >= 0 && name(k, pinned) == s
}

// shard spreads files over 256 subdirectories.
func (d *Disk) path(k Key, pinned bool) (dir, file string) {
	dir = filepath.Join(d.blocks(), fmt.Sprintf("%02x", uint64(k.Seg)&0xff))
	return dir, filepath.Join(dir, name(k, pinned))
}

// SetMax changes the limit and evicts down to it. Pins may take at most
// config.DefaultPinFraction of it; pins already over that stay until dropped.
func (d *Disk) SetMax(maxBytes int64) {
	d.mu.Lock()
	d.max = maxBytes
	d.pinMax = int64(float64(maxBytes) * config.DefaultPinFraction)
	victims := d.evict()
	d.mu.Unlock()
	d.remove(victims)
}

// Used is the bytes the index believes are on disk, pinned ones included.
func (d *Disk) Used() int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.used
}

// PinnedBytes is the part of Used that is pinned.
func (d *Disk) PinnedBytes() int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.pinnedBytes
}

// Pinned reports whether the block is pinned.
func (d *Disk) Pinned(k Key) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.pinned[k]
	return ok
}

// Has reports whether the index holds the block with exactly n bytes. It does
// not read the file or change recency.
func (d *Disk) Has(k Key, n int) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if sz, ok := d.pinned[k]; ok {
		return sz == int64(n)
	}
	e, ok := d.m[k]
	return ok && e.Value.(*diskEnt).size == int64(n)
}

// Get returns the block if it is on disk and exactly n bytes long. Anything
// else (missing file, deleted directory, wrong size) is a miss, and the entry
// is forgotten.
func (d *Disk) Get(k Key, n int) ([]byte, bool) {
	d.mu.Lock()
	pinSize, isPinned := d.pinned[k]
	e, ok := d.m[k]
	var seen *diskEnt
	if ok && !isPinned {
		d.ll.MoveToFront(e)
		seen = e.Value.(*diskEnt)
	}
	d.mu.Unlock()
	if !ok && !isPinned {
		return nil, false
	}
	_, p := d.path(k, isPinned)
	data, err := os.ReadFile(p)
	if err != nil || len(data) != n {
		d.forget(k, isPinned, seen, pinSize, p, err == nil) // a wrong-sized file is garbage: delete it too
		return nil, false
	}
	return data, true
}

// forget drops the index entry a failed read looked at, and with removeFile
// its file. If the entry was replaced since (seen for an unpinned block, size
// for a pinned one), a Put has already stored a fresh block: leave it alone,
// or its accounting would go and its file would be stranded on disk.
func (d *Disk) forget(k Key, pinned bool, seen *diskEnt, pinSize int64, path string, removeFile bool) {
	d.mu.Lock()
	if pinned {
		sz, ok := d.pinned[k]
		if !ok || sz != pinSize {
			d.mu.Unlock()
			return
		}
		d.used -= sz
		d.pinnedBytes -= sz
		delete(d.pinned, k)
	} else {
		e, ok := d.m[k]
		if !ok || e.Value.(*diskEnt) != seen {
			d.mu.Unlock()
			return
		}
		d.used -= seen.size
		d.ll.Remove(e)
		delete(d.m, k)
	}
	d.mu.Unlock()
	if removeFile {
		os.Remove(path)
	}
}

// Put writes the block (atomically: temp file, then rename) and evicts old
// ones. It returns an error if the disk refused, which callers may ignore. A
// block that is already pinned stays as it is.
func (d *Disk) Put(k Key, data []byte) error {
	n := int64(len(data))
	d.mu.Lock()
	_, isPinned := d.pinned[k]
	tooBig := n > d.max
	d.mu.Unlock()
	if tooBig || isPinned {
		return nil
	}
	dir, p := d.path(k, false)
	if err := d.write(dir, p, data); err != nil {
		return err
	}
	d.mu.Lock()
	if e, ok := d.m[k]; ok {
		d.used -= e.Value.(*diskEnt).size
		d.ll.Remove(e)
	}
	d.m[k] = d.ll.PushFront(&diskEnt{k, n})
	d.used += n
	victims := d.evict()
	d.mu.Unlock()
	d.remove(victims)
	return nil
}

// PutPinned stores the block as pinned. It reports false (and stores
// nothing) if pinning would exceed the pin budget; the caller then uses Put.
func (d *Disk) PutPinned(k Key, data []byte) (bool, error) {
	n := int64(len(data))
	d.mu.Lock()
	if _, ok := d.pinned[k]; ok {
		d.mu.Unlock()
		return true, nil
	}
	over := d.pinnedBytes+n > d.pinMax
	d.mu.Unlock()
	if over {
		return false, nil
	}
	dir, p := d.path(k, true)
	if err := d.write(dir, p, data); err != nil {
		return false, err
	}
	d.mu.Lock()
	var old string
	if e, ok := d.m[k]; ok { // it was cached unpinned: the pinned copy replaces it
		d.used -= e.Value.(*diskEnt).size
		d.ll.Remove(e)
		delete(d.m, k)
		_, old = d.path(k, false)
	}
	d.pinned[k] = n
	d.pinnedBytes += n
	d.used += n
	victims := d.evict()
	d.mu.Unlock()
	d.remove(append(victims, old))
	return true, nil
}

func (d *Disk) write(dir, p string, data []byte) error {
	f, err := os.CreateTemp(dir, tmpPrefix+"*")
	if errors.Is(err, fs.ErrNotExist) { // the cache dir was deleted under us
		if err = os.MkdirAll(dir, 0o700); err == nil {
			f, err = os.CreateTemp(dir, tmpPrefix+"*")
		}
	}
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(f.Name(), p)
	}
	if err != nil {
		os.Remove(f.Name())
	}
	return err
}

// Expire deletes every block whose file was written more than maxAge ago,
// pinned or not. A block stored again meanwhile has a fresh file and stays.
func (d *Disk) Expire(maxAge time.Duration) {
	cut := time.Now().Add(-maxAge)
	type old struct {
		k      Key
		pinned bool
		path   string
	}
	var olds []old
	filepath.WalkDir(d.blocks(), func(p string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return nil
		}
		k, pinned, ok := parseName(e.Name())
		if info, ierr := e.Info(); ok && ierr == nil && info.ModTime().Before(cut) {
			olds = append(olds, old{k, pinned, p})
		}
		return nil
	})
	for _, o := range olds {
		d.mu.Lock()
		// Look again under the lock: a Put may have replaced the file since the walk.
		if info, err := os.Stat(o.path); err == nil && !info.ModTime().Before(cut) {
			d.mu.Unlock()
			continue
		}
		if o.pinned {
			if sz, ok := d.pinned[o.k]; ok {
				d.used -= sz
				d.pinnedBytes -= sz
				delete(d.pinned, o.k)
			}
		} else if e, ok := d.m[o.k]; ok {
			d.used -= e.Value.(*diskEnt).size
			d.ll.Remove(e)
			delete(d.m, o.k)
		}
		os.Remove(o.path)
		d.mu.Unlock()
	}
}

// DropWhere removes every block, pinned or not, whose key matches.
func (d *Disk) DropWhere(pred func(Key) bool) {
	d.mu.Lock()
	var victims []string
	for k, sz := range d.pinned {
		if pred(k) {
			d.used -= sz
			d.pinnedBytes -= sz
			delete(d.pinned, k)
			_, p := d.path(k, true)
			victims = append(victims, p)
		}
	}
	for k, e := range d.m {
		if pred(k) {
			d.used -= e.Value.(*diskEnt).size
			d.ll.Remove(e)
			delete(d.m, k)
			_, p := d.path(k, false)
			victims = append(victims, p)
		}
	}
	d.mu.Unlock()
	d.remove(victims)
}

// evict drops unpinned entries from the index until it fits (or only pins
// are left) and returns their paths. The caller holds mu and deletes the
// files after releasing it.
func (d *Disk) evict() []string {
	var victims []string
	for d.used > d.max && d.ll.Len() > 0 {
		old := d.ll.Back()
		ent := old.Value.(*diskEnt)
		d.ll.Remove(old)
		delete(d.m, ent.k)
		d.used -= ent.size
		_, p := d.path(ent.k, false)
		victims = append(victims, p)
	}
	return victims
}

func (d *Disk) remove(paths []string) {
	for _, p := range paths {
		if p != "" {
			os.Remove(p)
		}
	}
}

// FreeBytes is what an unprivileged user can still write on the drive holding dir.
func FreeBytes(dir string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return int64(uint64(st.Bavail) * uint64(st.Bsize)), nil
}
