package meta

import (
	"context"
	"fmt"
)

// Test helpers: production code makes files only through CreateUpload and
// deletes only through Remove.

// CreateFile makes a file of the given size, to be split into segSize segments.
func (d *DB) CreateFile(ctx context.Context, parent int64, name string, size, segSize int64) (Inode, error) {
	if size < 0 || segSize <= 0 {
		return Inode{}, fmt.Errorf("%w: size %d, segment size %d", ErrInvalid, size, segSize)
	}
	return d.create(ctx, parent, name, false, size, segSize, "")
}

// Delete removes a file (and its segment rows) or an empty directory. It
// returns the deleted file's segments so the caller can remove the
// Telegram messages.
func (d *DB) Delete(ctx context.Context, id int64) ([]Segment, error) {
	return d.delete(ctx, id, false)
}
