package meta

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// Inode is a directory or a file. Size and SegSize are 0 for directories.
type Inode struct {
	ID, ParentID int64
	Name         string
	IsDir        bool
	MtimeNS      int64
	Size         int64  // files: total bytes
	SegSize      int64  // files: segment size this file was split with
	UUID         string // files: id stamped into every segment caption
	Ready        bool   // false while an upload is incomplete
	EncNonce     []byte // files: keystream nonce; nil if stored in the clear
	KeyID        []byte // files: fingerprint of the key used; nil if in the clear
}

// Encrypted reports whether the file's bytes are encrypted in Telegram.
func (n Inode) Encrypted() bool { return len(n.EncNonce) > 0 }

const inodeSelect = `SELECT i.id, i.parent_id, i.name, i.is_dir, i.mtime_ns,
	COALESCE(f.size, 0), COALESCE(f.segment_size, 0), COALESCE(f.uuid, ''), COALESCE(f.ready, 1), f.enc_nonce, f.key_id
	FROM inodes i LEFT JOIN files f ON f.inode_id = i.id `

type scanner interface{ Scan(...any) error }

func scanInode(s scanner) (Inode, error) {
	var n Inode
	err := s.Scan(&n.ID, &n.ParentID, &n.Name, &n.IsDir, &n.MtimeNS, &n.Size, &n.SegSize, &n.UUID, &n.Ready, &n.EncNonce, &n.KeyID)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return n, err
}

// visible hides files whose upload is not finished.
const visible = " AND COALESCE(f.ready, 1) = 1 "

// Get returns an inode by id.
func (d *DB) Get(ctx context.Context, id int64) (Inode, error) {
	return scanInode(d.rd.QueryRowContext(ctx, inodeSelect+"WHERE i.id = ?"+visible, id))
}

// Lookup finds name inside the directory parent.
func (d *DB) Lookup(ctx context.Context, parent int64, name string) (Inode, error) {
	return scanInode(d.rd.QueryRowContext(ctx, inodeSelect+"WHERE i.parent_id = ? AND i.name = ?"+visible, parent, name))
}

// Pending is Lookup that also finds a file whose upload is not finished.
func (d *DB) Pending(ctx context.Context, parent int64, name string) (Inode, error) {
	return scanInode(d.rd.QueryRowContext(ctx, inodeSelect+"WHERE i.parent_id = ? AND i.name = ?", parent, name))
}

// List returns the children of a directory, ordered by name.
func (d *DB) List(ctx context.Context, parent int64) ([]Inode, error) {
	rows, err := d.rd.QueryContext(ctx, inodeSelect+"WHERE i.parent_id = ?"+visible+"ORDER BY i.name", parent)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Inode
	for rows.Next() {
		n, err := scanInode(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func txInode(ctx context.Context, tx *sql.Tx, id int64) (Inode, error) {
	return scanInode(tx.QueryRowContext(ctx, inodeSelect+"WHERE i.id = ?", id))
}

// requireDir fails with ErrNotFound / ErrNotDir unless id is a directory.
func requireDir(ctx context.Context, tx *sql.Tx, id int64) error {
	p, err := txInode(ctx, tx, id)
	if err != nil {
		return err
	}
	if !p.IsDir {
		return fmt.Errorf("%w: inode %d", ErrNotDir, id)
	}
	return nil
}

func nameTaken(ctx context.Context, tx *sql.Tx, parent int64, name string) (int64, bool, error) {
	var id int64
	err := tx.QueryRowContext(ctx, "SELECT id FROM inodes WHERE parent_id = ? AND name = ?", parent, name).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	return id, err == nil, err
}

// CreateDir makes a directory.
func (d *DB) CreateDir(ctx context.Context, parent int64, name string) (Inode, error) {
	return d.create(ctx, parent, name, true, 0, 0, "")
}

// CreateUpload makes a file that stays hidden (see Pending) until Finish.
func (d *DB) CreateUpload(ctx context.Context, parent int64, name string, size, segSize int64, uuid string) (Inode, error) {
	if size < 0 || segSize <= 0 || uuid == "" {
		return Inode{}, fmt.Errorf("%w: size %d, segment size %d, uuid %q", ErrInvalid, size, segSize, uuid)
	}
	return d.create(ctx, parent, name, false, size, segSize, uuid)
}

// SetEncryption records that an upload still in progress is encrypted with the
// key behind keyID, using nonce. It is only allowed before Finish: a visible
// file's encryption never changes.
func (d *DB) SetEncryption(ctx context.Context, id int64, nonce, keyID []byte) error {
	if len(nonce) == 0 || len(keyID) == 0 {
		return fmt.Errorf("%w: empty nonce or key id", ErrInvalid)
	}
	return d.write(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, "UPDATE files SET enc_nonce = ?, key_id = ? WHERE inode_id = ? AND ready = 0", nonce, keyID, id)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return fmt.Errorf("%w: inode %d is not an unfinished upload", ErrNotFound, id)
		}
		return nil
	})
}

// Finish makes an upload visible, but only once every segment is committed.
func (d *DB) Finish(ctx context.Context, id int64) error {
	return d.write(ctx, func(tx *sql.Tx) error {
		n, err := txInode(ctx, tx, id)
		if err != nil {
			return err
		}
		if n.IsDir {
			return fmt.Errorf("%w: inode %d is a directory", ErrInvalid, id)
		}
		segs, err := querySegments(ctx, tx, id)
		if err != nil {
			return err
		}
		if int64(len(segs)) != (n.Size+n.SegSize-1)/n.SegSize {
			return fmt.Errorf("%w: inode %d has %d segments registered, needs %d", ErrInvalid, id, len(segs), (n.Size+n.SegSize-1)/n.SegSize)
		}
		for _, s := range segs {
			if s.State != SegCommitted {
				return fmt.Errorf("%w: segment %d of inode %d is %s", ErrInvalid, s.Index, id, s.State)
			}
		}
		_, err = tx.ExecContext(ctx, "UPDATE files SET ready = 1 WHERE inode_id = ?", id)
		return err
	})
}

func (d *DB) create(ctx context.Context, parent int64, name string, isDir bool, size, segSize int64, uuid string) (Inode, error) {
	if err := validName(name); err != nil {
		return Inode{}, err
	}
	var out Inode
	err := d.write(ctx, func(tx *sql.Tx) error {
		if err := requireDir(ctx, tx, parent); err != nil {
			return err
		}
		if _, taken, err := nameTaken(ctx, tx, parent, name); err != nil || taken {
			if err == nil {
				err = fmt.Errorf("%w: %q", ErrExists, name)
			}
			return err
		}
		res, err := tx.ExecContext(ctx, "INSERT INTO inodes(parent_id, name, is_dir, mtime_ns) VALUES (?,?,?,?)",
			parent, name, isDir, nowNS())
		if err != nil {
			return err
		}
		id, err := res.LastInsertId()
		if err != nil {
			return err
		}
		if !isDir {
			if _, err := tx.ExecContext(ctx, "INSERT INTO files(inode_id, size, segment_size, uuid, ready) VALUES (?,?,?,?,?)", id, size, segSize, uuid, uuid == ""); err != nil {
				return err
			}
		}
		out, err = txInode(ctx, tx, id)
		return err
	})
	return out, err
}

// Rename moves id to newParent/newName. It never replaces: an existing
// target is ErrExists. A directory cannot move into itself or a descendant.
func (d *DB) Rename(ctx context.Context, id, newParent int64, newName string) error {
	if err := validName(newName); err != nil {
		return err
	}
	if id == RootID {
		return fmt.Errorf("%w: cannot rename the root", ErrInvalid)
	}
	return d.write(ctx, func(tx *sql.Tx) error {
		if _, err := txInode(ctx, tx, id); err != nil {
			return err
		}
		if err := requireDir(ctx, tx, newParent); err != nil {
			return err
		}
		if other, taken, err := nameTaken(ctx, tx, newParent, newName); err != nil {
			return err
		} else if taken && other != id {
			return fmt.Errorf("%w: %q", ErrExists, newName)
		}
		// Walk from the new parent up to the root; meeting id means a cycle.
		var cycle bool
		err := tx.QueryRowContext(ctx, `WITH RECURSIVE up(id) AS (
				SELECT ?1 UNION ALL
				SELECT i.parent_id FROM inodes i JOIN up ON i.id = up.id WHERE i.parent_id <> 0)
			SELECT EXISTS(SELECT 1 FROM up WHERE id = ?2)`, newParent, id).Scan(&cycle)
		if err != nil {
			return err
		}
		if cycle {
			return fmt.Errorf("%w: cannot move inode %d into itself", ErrInvalid, id)
		}
		_, err = tx.ExecContext(ctx, "UPDATE inodes SET parent_id = ?, name = ?, mtime_ns = ? WHERE id = ?",
			newParent, newName, nowNS(), id)
		return err
	})
}

// Remove deletes a file (or an empty directory) whose messages are still in Telegram: in the
// same transaction it queues every committed segment as a tombstone (see
// Tombstones), so the file is gone at once and the messages are removed later.
// It returns how many tombstones it queued.
func (d *DB) Remove(ctx context.Context, id int64) (int, error) {
	segs, err := d.delete(ctx, id, true)
	n := 0
	for _, sg := range segs {
		if sg.State == SegCommitted {
			n++
		}
	}
	return n, err
}

func (d *DB) delete(ctx context.Context, id int64, tombstone bool) ([]Segment, error) {
	if id == RootID {
		return nil, fmt.Errorf("%w: cannot delete the root", ErrInvalid)
	}
	var segs []Segment
	err := d.write(ctx, func(tx *sql.Tx) error {
		n, err := txInode(ctx, tx, id)
		if err != nil {
			return err
		}
		if n.IsDir {
			var has bool
			if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM inodes WHERE parent_id = ?)", id).Scan(&has); err != nil {
				return err
			}
			if has {
				return fmt.Errorf("%w: inode %d", ErrNotEmpty, id)
			}
		} else if segs, err = querySegments(ctx, tx, id); err != nil {
			return err
		}
		if tombstone {
			for _, sg := range segs {
				if sg.State != SegCommitted {
					continue
				}
				if _, err := tx.ExecContext(ctx, "INSERT INTO tombstones(channel_id, message_id, deleted_ns) VALUES (?,?,?)",
					sg.ChannelID, sg.MessageID, nowNS()); err != nil {
					return err
				}
			}
		}
		// files and segments go with it via ON DELETE CASCADE.
		_, err = tx.ExecContext(ctx, "DELETE FROM inodes WHERE id = ?", id)
		return err
	})
	if err != nil {
		return nil, err
	}
	return segs, nil
}

// subtree selects id and every inode under it.
const subtree = `WITH RECURSIVE sub(id) AS (
	SELECT ?1 UNION ALL SELECT i.id FROM inodes i JOIN sub ON i.parent_id = sub.id) `

// TreeInfo counts the files under id (id itself if it is a file), hidden
// unfinished uploads included, and their total size.
func (d *DB) TreeInfo(ctx context.Context, id int64) (files int, bytes int64, err error) {
	err = d.rd.QueryRowContext(ctx, subtree+"SELECT COUNT(*), COALESCE(SUM(size), 0) FROM files WHERE inode_id IN (SELECT id FROM sub)", id).Scan(&files, &bytes)
	return files, bytes, err
}

// RemoveTree is Remove for a directory that is not empty: in one transaction it
// queues every committed segment under id as a tombstone and deletes id with
// everything below it. It returns how many tombstones it queued.
func (d *DB) RemoveTree(ctx context.Context, id int64) (int, error) {
	if id == RootID {
		return 0, fmt.Errorf("%w: cannot delete the root", ErrInvalid)
	}
	var n int
	err := d.write(ctx, func(tx *sql.Tx) error {
		if _, err := txInode(ctx, tx, id); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, subtree+`INSERT INTO tombstones(channel_id, message_id, deleted_ns)
			SELECT channel_id, message_id, ?2 FROM segments
			WHERE state = 'committed' AND inode_id IN (SELECT id FROM sub)`, id, nowNS())
		if err != nil {
			return err
		}
		queued, _ := res.RowsAffected()
		n = int(queued)
		// files and segments go with their inodes via ON DELETE CASCADE.
		_, err = tx.ExecContext(ctx, subtree+"DELETE FROM inodes WHERE id IN (SELECT id FROM sub)", id)
		return err
	})
	return n, err
}

// UsedBytes is the total size of all ready files, for statfs.
func (d *DB) UsedBytes(ctx context.Context) (int64, error) {
	var n int64
	err := d.rd.QueryRowContext(ctx, "SELECT COALESCE(SUM(size), 0) FROM files WHERE ready = 1").Scan(&n)
	return n, err
}

// FileCount is the number of ready files.
func (d *DB) FileCount(ctx context.Context) (int64, error) {
	var n int64
	err := d.rd.QueryRowContext(ctx, "SELECT COUNT(*) FROM files WHERE ready = 1").Scan(&n)
	return n, err
}

// Tombstone is a Telegram message that belongs to no file any more.
type Tombstone struct {
	ID, ChannelID, MessageID int64
}

// Tombstones returns up to limit messages waiting for removal, oldest first.
func (d *DB) Tombstones(ctx context.Context, limit int) ([]Tombstone, error) {
	rows, err := d.rd.QueryContext(ctx, "SELECT id, channel_id, message_id FROM tombstones ORDER BY id LIMIT ?", limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Tombstone
	for rows.Next() {
		var t Tombstone
		if err := rows.Scan(&t.ID, &t.ChannelID, &t.MessageID); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// ClearTombstones forgets messages that were removed from Telegram.
func (d *DB) ClearTombstones(ctx context.Context, ids []int64) error {
	return d.write(ctx, func(tx *sql.Tx) error {
		for _, id := range ids {
			if _, err := tx.ExecContext(ctx, "DELETE FROM tombstones WHERE id = ?", id); err != nil {
				return err
			}
		}
		return nil
	})
}

// MessageRef is where a segment lives: a message id is only unique per channel.
type MessageRef struct{ ChannelID, MessageID int64 }

// LiveMessages is the set of Telegram messages that committed segments of
// existing files point at.
func (d *DB) LiveMessages(ctx context.Context) (map[MessageRef]struct{}, error) {
	rows, err := d.rd.QueryContext(ctx, "SELECT channel_id, message_id FROM segments WHERE state = ? AND message_id > 0", SegCommitted)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	live := map[MessageRef]struct{}{}
	for rows.Next() {
		var m MessageRef
		if err := rows.Scan(&m.ChannelID, &m.MessageID); err != nil {
			return nil, err
		}
		live[m] = struct{}{}
	}
	return live, rows.Err()
}
