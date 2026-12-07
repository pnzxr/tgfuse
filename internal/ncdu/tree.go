// Package ncdu is a disk-usage browser for the stored library, in the style
// of ncdu. It reads SQLite only and never changes anything.
package ncdu

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/progress"
)

// Node is a directory or a file with the totals under it.
type Node struct {
	Name   string
	IsDir  bool
	Size   int64 // bytes, summed for directories
	Files  int64 // files at or under this node
	Parent *Node
	Kids   []*Node // directories only; sorted by SortKids
}

// Build reads the whole tree below the root from SQLite.
func Build(ctx context.Context, db *meta.DB) (*Node, error) {
	root := &Node{Name: "/", IsDir: true}
	return root, fill(ctx, db, root, meta.RootID)
}

func fill(ctx context.Context, db *meta.DB, n *Node, id int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	list, err := db.List(ctx, id)
	if err != nil {
		return err
	}
	for _, c := range list {
		k := &Node{Name: c.Name, IsDir: c.IsDir, Parent: n}
		if c.IsDir {
			if err := fill(ctx, db, k, c.ID); err != nil {
				return err
			}
		} else {
			k.Size, k.Files = c.Size, 1
		}
		n.Kids = append(n.Kids, k)
		n.Size += k.Size
		n.Files += k.Files
	}
	n.SortKids(false)
	return nil
}

// SortKids orders the children by size, largest first, or by name.
func (n *Node) SortKids(byName bool) {
	sort.SliceStable(n.Kids, func(i, j int) bool {
		a, b := n.Kids[i], n.Kids[j]
		if byName {
			return strings.ToLower(a.Name) < strings.ToLower(b.Name)
		}
		if a.Size != b.Size {
			return a.Size > b.Size
		}
		return strings.ToLower(a.Name) < strings.ToLower(b.Name)
	})
}

// Path is the node's slash path from the root.
func (n *Node) Path() string {
	if n.Parent == nil {
		return "/"
	}
	p := n.Parent.Path()
	if p == "/" {
		return "/" + n.Name
	}
	return p + "/" + n.Name
}

// Find walks a slash path down from n; nil if it does not exist.
func (n *Node) Find(path string) *Node {
	cur := n
	for _, part := range strings.Split(path, "/") {
		if part == "" {
			continue
		}
		var next *Node
		for _, k := range cur.Kids {
			if k.Name == part {
				next = k
				break
			}
		}
		if next == nil {
			return nil
		}
		cur = next
	}
	return cur
}

// Print writes the children of n, largest first, one per line: the
// non-interactive view for pipes and scripts.
func Print(w io.Writer, n *Node) {
	for _, k := range n.Kids {
		name := k.Name
		if k.IsDir {
			name += "/"
		}
		fmt.Fprintf(w, "%10s  %s\n", progress.Bytes(k.Size), name)
	}
}
