package meta

import (
	"context"
	"database/sql"
	"fmt"
)

// SegState is where a segment is in its upload life.
type SegState string

const (
	SegPending   SegState = "pending"
	SegUploading SegState = "uploading"
	SegCommitted SegState = "committed"
	SegFailed    SegState = "failed"
)

func (s SegState) valid() bool {
	return s == SegPending || s == SegUploading || s == SegCommitted || s == SegFailed
}

// Segment is one Telegram document of a file. ChannelID and MessageID are
// 0 until committed.
type Segment struct {
	InodeID   int64
	Index     int
	Size      int64
	State     SegState
	ChannelID int64
	MessageID int64
	SHA256    []byte // nil until committed
}

const segSelect = "SELECT inode_id, idx, size, state, channel_id, message_id, sha256 FROM segments "

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func querySegments(ctx context.Context, q queryer, inode int64) ([]Segment, error) {
	rows, err := q.QueryContext(ctx, segSelect+"WHERE inode_id = ? ORDER BY idx", inode)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Segment
	for rows.Next() {
		var s Segment
		if err := rows.Scan(&s.InodeID, &s.Index, &s.Size, &s.State, &s.ChannelID, &s.MessageID, &s.SHA256); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// Segments returns a file's segments ordered by index.
func (d *DB) Segments(ctx context.Context, inode int64) ([]Segment, error) {
	return querySegments(ctx, d.rd, inode)
}

// AddSegment registers a pending segment of a file.
func (d *DB) AddSegment(ctx context.Context, inode int64, index int, size int64) error {
	if index < 0 || size <= 0 {
		return fmt.Errorf("%w: segment index %d, size %d", ErrInvalid, index, size)
	}
	return d.write(ctx, func(tx *sql.Tx) error {
		n, err := txInode(ctx, tx, inode)
		if err != nil {
			return err
		}
		if n.IsDir {
			return fmt.Errorf("%w: inode %d is a directory", ErrInvalid, inode)
		}
		var has bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM segments WHERE inode_id = ? AND idx = ?)", inode, index).Scan(&has); err != nil {
			return err
		}
		if has {
			return fmt.Errorf("%w: segment %d of inode %d", ErrExists, index, inode)
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO segments(inode_id, idx, size, state) VALUES (?,?,?,?)",
			inode, index, size, SegPending)
		return err
	})
}

// CommitSegment records where the uploaded segment lives and its SHA-256, and
// marks it committed.
func (d *DB) CommitSegment(ctx context.Context, inode int64, index int, channelID, messageID int64, sha256 []byte) error {
	if channelID == 0 || messageID <= 0 || len(sha256) != 32 {
		return fmt.Errorf("%w: channel %d, message %d, hash of %d bytes", ErrInvalid, channelID, messageID, len(sha256))
	}
	return d.updateSegment(ctx, inode, index,
		"UPDATE segments SET state = ?, channel_id = ?, message_id = ?, sha256 = ? WHERE inode_id = ? AND idx = ?",
		SegCommitted, channelID, messageID, sha256, inode, index)
}

// SetSegmentState changes a segment's state, e.g. to uploading or failed.
// It clears the location (ids are non-zero only while committed); use
// CommitSegment to commit.
func (d *DB) SetSegmentState(ctx context.Context, inode int64, index int, state SegState) error {
	if !state.valid() || state == SegCommitted {
		return fmt.Errorf("%w: state %q", ErrInvalid, state)
	}
	return d.updateSegment(ctx, inode, index,
		"UPDATE segments SET state = ?, channel_id = 0, message_id = 0, sha256 = NULL WHERE inode_id = ? AND idx = ?", state, inode, index)
}

func (d *DB) updateSegment(ctx context.Context, inode int64, index int, query string, args ...any) error {
	return d.write(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, query, args...)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return fmt.Errorf("%w: segment %d of inode %d", ErrNotFound, index, inode)
		}
		return nil
	})
}
