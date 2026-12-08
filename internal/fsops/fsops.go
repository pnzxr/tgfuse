// Package fsops holds the namespace commands (mkdir, mv, rm) and the
// background removal of deleted files' Telegram messages. mkdir and mv touch
// only the database; rm deletes the file from the database at once and queues
// its messages as tombstones for the Purger.
package fsops

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/pnzxr/tgfuse/internal/meta"
)

func split(remote string) ([]string, error) {
	p := strings.Trim(path.Clean("/"+remote), "/")
	if p == "" {
		return nil, fmt.Errorf("remote path %q is empty", remote)
	}
	return strings.Split(p, "/"), nil
}

// resolve walks parts from the root; every part but the last must be a directory.
func resolve(ctx context.Context, db *meta.DB, parts []string) (meta.Inode, error) {
	n := meta.Inode{ID: meta.RootID, IsDir: true}
	for _, name := range parts {
		if !n.IsDir {
			return meta.Inode{}, meta.ErrNotDir
		}
		var err error
		if n, err = db.Lookup(ctx, n.ID, name); err != nil {
			return meta.Inode{}, err
		}
	}
	return n, nil
}

// Mkdir creates the directory and any missing parents. The directory itself
// must not exist yet.
func Mkdir(ctx context.Context, db *meta.DB, remote string) error {
	parts, err := split(remote)
	if err != nil {
		return err
	}
	parent := meta.RootID
	for i, name := range parts {
		n, err := db.Lookup(ctx, parent, name)
		last := i == len(parts)-1
		switch {
		case errors.Is(err, meta.ErrNotFound):
			n, err = db.CreateDir(ctx, parent, name)
		case err == nil && last:
			return fmt.Errorf("%s: %w", remote, meta.ErrExists)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", remote, err)
		}
		if !n.IsDir {
			return fmt.Errorf("%s: %q is a file, not a directory", remote, name)
		}
		parent = n.ID
	}
	return nil
}

// Move renames oldPath to newPath. If newPath is an existing directory the
// item moves into it, keeping its name. It never replaces anything.
func Move(ctx context.Context, db *meta.DB, oldPath, newPath string) error {
	op, err := split(oldPath)
	if err != nil {
		return err
	}
	np, err := split(newPath)
	if err != nil {
		return err
	}
	src, err := resolve(ctx, db, op)
	if err != nil {
		return fmt.Errorf("%s: %w", oldPath, err)
	}
	parent, name := meta.Inode{}, np[len(np)-1]
	if dst, err := resolve(ctx, db, np); err == nil && dst.IsDir {
		parent, name = dst, op[len(op)-1] // mv a b/  where b is a directory
	} else if parent, err = resolve(ctx, db, np[:len(np)-1]); err != nil {
		return fmt.Errorf("%s: %w", newPath, err)
	}
	if !parent.IsDir {
		return fmt.Errorf("%s: %w", newPath, meta.ErrNotDir)
	}
	if err := db.Rename(ctx, src.ID, parent.ID, name); err != nil {
		return fmt.Errorf("%s -> %s: %w", oldPath, newPath, err)
	}
	return nil
}

// Remove deletes a file (or an empty directory) from the database and queues
// the Telegram messages of its segments. It returns how many were queued. The
// file is gone from listings the moment this returns; see Purger for the rest.
func Remove(ctx context.Context, db *meta.DB, remote string) (int, error) {
	parts, err := split(remote)
	if err != nil {
		return 0, err
	}
	n, err := resolve(ctx, db, parts)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", remote, err)
	}
	k, err := db.Remove(ctx, n.ID)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", remote, err)
	}
	return k, nil
}

// TreeInfo says what Remove-ing remote with RemoveAll would delete: whether it
// is a directory, and how many files and bytes are in it (a file counts as one).
func TreeInfo(ctx context.Context, db *meta.DB, remote string) (isDir bool, files int, bytes int64, err error) {
	parts, err := split(remote)
	if err != nil {
		return false, 0, 0, err
	}
	n, err := resolve(ctx, db, parts)
	if err != nil {
		return false, 0, 0, fmt.Errorf("%s: %w", remote, err)
	}
	files, bytes, err = db.TreeInfo(ctx, n.ID)
	return n.IsDir, files, bytes, err
}

// RemoveAll is Remove for a directory with things in it: it deletes everything
// under it too, in one step. It returns how many Telegram messages were queued.
func RemoveAll(ctx context.Context, db *meta.DB, remote string) (int, error) {
	parts, err := split(remote)
	if err != nil {
		return 0, err
	}
	n, err := resolve(ctx, db, parts)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", remote, err)
	}
	k, err := db.RemoveTree(ctx, n.ID)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", remote, err)
	}
	return k, nil
}
