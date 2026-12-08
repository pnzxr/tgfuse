package transfer

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"path/filepath"
	"strings"
	"sync"

	"github.com/pnzxr/tgfuse/internal/engine/chunker"
	"github.com/pnzxr/tgfuse/internal/meta"
)

// Result is what UploadDir did apart from the files it stored.
type Result struct {
	Uploaded int      // files stored by this run
	Existing []string // already stored under that name: left alone
	Ignored  []string // symlinks and other non-regular files: not uploaded
}

type dirJob struct {
	local  string
	rel    string // slash path inside the folder, for messages
	parent int64
	size   int64
	segs   int
}

func ensureDir(ctx context.Context, e *Env, parent int64, name string) (int64, error) {
	n, err := e.DB.Lookup(ctx, parent, name)
	if errors.Is(err, meta.ErrNotFound) {
		n, err = e.DB.CreateDir(ctx, parent, name)
	}
	if err != nil {
		return 0, err
	}
	if !n.IsDir {
		return 0, fmt.Errorf("%q is a file, not a directory", name)
	}
	return n.ID, nil
}

// UploadDir stores the files under local in the remote folder (made if
// missing, "/" is the root), keeping the sub-folders. At most parallel files
// upload at once; a finished file frees its place for the next one. A file
// that is already stored is left alone, and one that fails does not stop the
// others: the failures come back together at the end. Progress and Segments
// count the whole folder.
func UploadDir(ctx context.Context, e *Env, local, remote string, parallel int) (Result, error) {
	var res Result
	root, err := filepath.EvalSymlinks(local)
	if err != nil {
		return res, err
	}
	base := int64(meta.RootID)
	if p := strings.Trim(path.Clean("/"+remote), "/"); p != "" {
		for _, name := range strings.Split(p, "/") {
			if base, err = ensureDir(ctx, e, base, name); err != nil {
				return res, err
			}
		}
	}

	// Folders are made first, one by one, so the uploads never race to make the same one.
	var (
		jobs             []dirJob
		totalB, totalSeg int64
		dirs             = map[string]int64{".": base}
	)
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		if rel == "." {
			return nil
		}
		parent := dirs[filepath.Dir(rel)]
		switch {
		case d.IsDir():
			id, err := ensureDir(ctx, e, parent, d.Name())
			dirs[rel] = id
			return err
		case d.Type().IsRegular():
			info, err := d.Info()
			if err != nil {
				return err
			}
			segs, err := chunker.Split(info.Size(), e.SegSize)
			if err != nil {
				return err
			}
			jobs = append(jobs, dirJob{p, filepath.ToSlash(rel), parent, info.Size(), len(segs)})
			totalB += info.Size()
			totalSeg += int64(len(segs))
		default:
			res.Ignored = append(res.Ignored, filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil {
		return res, err
	}

	var (
		mu             sync.Mutex
		doneB, doneSeg int64
		fileB, fileSeg = make([]int64, len(jobs)), make([]int64, len(jobs))
		failures       []error
		report         = func() {
			if e.Progress != nil {
				e.Progress(doneB, totalB)
			}
			if e.Segments != nil {
				e.Segments(int(doneSeg), int(totalSeg))
			}
		}
		setB = func(i int, d int64) { mu.Lock(); doneB += d - fileB[i]; fileB[i] = d; report(); mu.Unlock() }
		setS = func(i int, d int64) { mu.Lock(); doneSeg += d - fileSeg[i]; fileSeg[i] = d; report(); mu.Unlock() }
	)
	report()
	err = each(ctx, len(jobs), parallel, func(ctx context.Context, i int) error {
		j := jobs[i]
		ef := *e // own callbacks: each file reports its own numbers
		ef.Progress = func(d, _ int64) { setB(i, d) }
		ef.Segments = func(d, _ int) { setS(i, int64(d)) }
		f, size, err := openRegular(j.local)
		if err == nil {
			err = ef.uploadFile(ctx, f, size, j.parent, filepath.Base(j.local))
			f.Close()
		}
		switch {
		case err == nil:
			mu.Lock()
			res.Uploaded++
			mu.Unlock()
		case ctx.Err() != nil:
			return ctx.Err() // Ctrl-C: stop, nothing to report for this file
		case errors.Is(err, meta.ErrExists) && !isDir(ctx, e, j.parent, filepath.Base(j.local)):
			setB(i, j.size)
			setS(i, int64(j.segs))
			mu.Lock()
			res.Existing = append(res.Existing, j.rel)
			mu.Unlock()
		default:
			mu.Lock()
			failures = append(failures, fmt.Errorf("%s: %w", j.rel, err))
			mu.Unlock()
		}
		return nil
	})
	if err != nil {
		return res, err
	}
	if len(failures) > 0 {
		return res, fmt.Errorf("%d of %d files failed:\n%w", len(failures), len(jobs), errors.Join(failures...))
	}
	return res, nil
}

// isDir reports whether name in parent is a folder: that is a clash, not a stored copy.
func isDir(ctx context.Context, e *Env, parent int64, name string) bool {
	n, err := e.DB.Lookup(ctx, parent, name)
	return err == nil && n.IsDir
}
