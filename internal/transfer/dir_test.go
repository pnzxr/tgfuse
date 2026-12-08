package transfer

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"context"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/tg"
	"io"
)

// gate counts how many different files (one UUID each) are sending a segment at once.
type gateState struct {
	mu       sync.Mutex
	inflight map[string]int
	peak     int
}

type gate struct {
	tg.Transport
	*gateState
}

// gates makes n bots sharing one counter.
func gates(r *rig, n int) (*gateState, []tg.Transport) {
	st := &gateState{}
	var ts []tg.Transport
	for i := 0; i < n; i++ {
		ts = append(ts, &gate{r.bot(), st})
	}
	return st, ts
}

func (g *gate) UploadSegment(ctx context.Context, name string, r io.Reader, size int64, c func() string) (tg.Segment, error) {
	id := name[:strings.LastIndex(name, "-")]
	g.mu.Lock()
	if g.inflight == nil {
		g.inflight = map[string]int{}
	}
	g.inflight[id]++
	g.peak = max(g.peak, len(g.inflight))
	g.mu.Unlock()
	time.Sleep(40 * time.Millisecond) // long enough for the other files to overlap
	defer func() {
		g.mu.Lock()
		if g.inflight[id]--; g.inflight[id] == 0 {
			delete(g.inflight, id)
		}
		g.mu.Unlock()
	}()
	return g.Transport.UploadSegment(ctx, name, r, size, c)
}

func mkTree(t *testing.T, r *rig, files int) string {
	t.Helper()
	root := filepath.Join(r.dir, "tree")
	for i := 0; i < files; i++ {
		sub := filepath.Join(root, "sub")
		if i%2 == 0 {
			sub = root
		}
		os.MkdirAll(sub, 0o755)
		data := []byte(strings.Repeat(string(rune('a'+i)), 100+i))
		if err := os.WriteFile(filepath.Join(sub, "f"+string(rune('0'+i))), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	os.MkdirAll(filepath.Join(root, "empty"), 0o755)
	os.Symlink(filepath.Join(root, "f0"), filepath.Join(root, "link"))
	return root
}

func TestUploadDirKeepsTreeAndRunsAtMostNAtOnce(t *testing.T) {
	r := newRig(t)
	g, bots := gates(r, 8)
	e := r.env(bots...)
	root := mkTree(t, r, 10)
	res, err := UploadDir(bg, e, root, "/lib/tree", 4)
	if err != nil {
		t.Fatal(err)
	}
	if res.Uploaded != 10 || len(res.Existing) != 0 || len(res.Ignored) != 1 || res.Ignored[0] != "link" {
		t.Fatalf("result %+v", res)
	}
	if g.peak != 4 {
		t.Errorf("peak files in flight = %d, want exactly 4", g.peak)
	}
	dst := filepath.Join(r.dir, "back")
	if err := Download(bg, e, "lib/tree/sub/f1", dst); err != nil {
		t.Fatal(err)
	}
	if sum(t, dst) != sum(t, filepath.Join(root, "sub", "f1")) {
		t.Error("content differs")
	}
	// An empty folder is kept too.
	lib, _ := r.db.Lookup(bg, meta.RootID, "lib")
	tree, _ := r.db.Lookup(bg, lib.ID, "tree")
	if n, err := r.db.Lookup(bg, tree.ID, "empty"); err != nil || !n.IsDir {
		t.Errorf("empty folder: %v %v", n, err)
	}
	// Running it again skips everything.
	res, err = UploadDir(bg, e, root, "/lib/tree", 4)
	if err != nil || res.Uploaded != 0 || len(res.Existing) != 10 {
		t.Fatalf("second run: %+v %v", res, err)
	}
}

func TestUploadDirParallelOne(t *testing.T) {
	r := newRig(t)
	g, bots := gates(r, 8)
	if _, err := UploadDir(bg, r.env(bots...), mkTree(t, r, 4), "/", 1); err != nil {
		t.Fatal(err)
	}
	if g.peak != 1 {
		t.Errorf("peak = %d, want 1", g.peak)
	}
	if !visible(r, "f0") || !visible(r, "sub") {
		t.Error("remote / should put the folder's contents in the root")
	}
}

func TestUploadDirOneFailureDoesNotStopTheRest(t *testing.T) {
	r := newRig(t)
	f := &flaky{Transport: r.bot(), failUpload: 2}
	res, err := UploadDir(bg, r.env(f), mkTree(t, r, 5), "d", 1)
	if err == nil || !strings.Contains(err.Error(), "1 of 5 files failed") {
		t.Fatalf("err = %v", err)
	}
	if res.Uploaded != 4 {
		t.Errorf("uploaded %d, want 4", res.Uploaded)
	}
}

func TestUploadDirFileOverFolderIsAFailureNotASkip(t *testing.T) {
	r := newRig(t)
	e := r.env(r.bot())
	if err := Mkdir(t, r, "d/f0"); err != nil {
		t.Fatal(err)
	}
	res, err := UploadDir(bg, e, mkTree(t, r, 1), "d", 1)
	if err == nil || len(res.Existing) != 0 || !strings.Contains(err.Error(), "f0") {
		t.Fatalf("res %+v err %v", res, err)
	}
}

// Mkdir makes the remote folders of a path.
func Mkdir(t *testing.T, r *rig, p string) error {
	parent := int64(meta.RootID)
	for _, name := range strings.Split(p, "/") {
		n, err := r.db.CreateDir(bg, parent, name)
		if err != nil {
			return err
		}
		parent = n.ID
	}
	return nil
}
