package ncdu

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pnzxr/tgfuse/internal/meta"
)

func tree(t *testing.T) *Node {
	t.Helper()
	ctx := context.Background()
	db, err := meta.Open(ctx, filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	movies, err := db.CreateDir(ctx, meta.RootID, "movies")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []struct {
		parent int64
		name   string
		size   int64
	}{{movies.ID, "a.mkv", 300}, {movies.ID, "b.mkv", 100}, {meta.RootID, "notes.txt", 50}} {
		ino, err := db.CreateUpload(ctx, f.parent, f.name, f.size, 1000, "uuid-"+f.name)
		if err != nil {
			t.Fatal(err)
		}
		// One segment (sizes stay under the 1000-byte segment size), then visible.
		if err := db.AddSegment(ctx, ino.ID, 0, f.size); err != nil {
			t.Fatal(err)
		}
		if err := db.CommitSegment(ctx, ino.ID, 0, -1001, ino.ID, make([]byte, 32)); err != nil {
			t.Fatal(err)
		}
		if err := db.Finish(ctx, ino.ID); err != nil {
			t.Fatal(err)
		}
	}
	root, err := Build(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func TestBuildTotalsAndOrder(t *testing.T) {
	root := tree(t)
	if root.Size != 450 || root.Files != 3 {
		t.Fatalf("root: %d bytes %d files", root.Size, root.Files)
	}
	if root.Kids[0].Name != "movies" || root.Kids[0].Size != 400 {
		t.Fatalf("largest first: %+v", root.Kids[0])
	}
	if n := root.Find("/movies/b.mkv"); n == nil || n.Path() != "/movies/b.mkv" {
		t.Fatalf("Find: %v", n)
	}
	if root.Find("/nope") != nil {
		t.Fatal("Find invented a node")
	}
	var b bytes.Buffer
	Print(&b, root)
	if !strings.Contains(b.String(), "movies/") || !strings.Contains(b.String(), "notes.txt") {
		t.Fatalf("Print: %q", b.String())
	}
}

func TestViewKeys(t *testing.T) {
	root := tree(t)
	v := &view{cur: root}
	v.key("j", 24) // notes.txt
	if v.sel != 1 {
		t.Fatalf("sel %d", v.sel)
	}
	v.key("\r", 24) // a file: nothing to open
	if v.cur != root {
		t.Fatal("opened a file")
	}
	v.key("k", 24)
	v.key("\x1b[C", 24) // into movies
	if v.cur.Name != "movies" {
		t.Fatalf("in %q", v.cur.Name)
	}
	v.key("j", 24)
	v.key("j", 24)
	v.key("j", 24) // clamped
	if v.sel != 1 {
		t.Fatalf("sel %d, want 1", v.sel)
	}
	v.key("\x1b[D", 24) // back; selection returns to movies
	if v.cur != root || v.sel != 0 {
		t.Fatalf("back: %q sel %d", v.cur.Name, v.sel)
	}
	if v.key("q", 24) {
		t.Fatal("q did not quit")
	}
	out := v.render(24, 40)
	if !strings.Contains(out, "movies") {
		t.Fatalf("render: %q", out)
	}
}
