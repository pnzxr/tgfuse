// Package meta is the embedded SQLite metadata store: the directory tree,
// files and where their segments live in Telegram. ls/stat are served from
// here only.
//
// All writes go through one goroutine (one connection); reads use a
// separate connection pool, so WAL lets them run alongside the writer.
package meta

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

const (
	// EnvDB overrides the database path.
	EnvDB = "TGFUSE_DB"
	// RootID is the inode of the mount root.
	RootID int64 = 1

	busyTimeoutMS = 5000
	readConns     = 4
)

var (
	ErrNotFound = errors.New("meta: not found")
	ErrExists   = errors.New("meta: already exists")
	ErrNotEmpty = errors.New("meta: directory not empty")
	ErrNotDir   = errors.New("meta: not a directory")
	ErrInvalid  = errors.New("meta: invalid argument")
	ErrClosed   = errors.New("meta: closed")
)

// DefaultPath is $TGFUSE_DB, else ~/.local/share/tgfuse/tgfuse.db.
func DefaultPath() (string, error) {
	if p := os.Getenv(EnvDB); p != "" {
		return p, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".local", "share", "tgfuse", "tgfuse.db"), nil
}

// DB is safe for concurrent use.
type DB struct {
	rd, wr  *sql.DB
	jobs    chan job
	closing chan struct{}
	done    chan struct{}
	once    sync.Once
}

type job struct {
	ctx context.Context
	fn  func(*sql.Tx) error
	res chan error // buffered: the writer never blocks on a gone caller
}

// Open opens (creating and migrating if needed) the database at path; an
// empty path means DefaultPath.
func Open(ctx context.Context, path string) (*DB, error) {
	if path == "" {
		var err error
		if path, err = DefaultPath(); err != nil {
			return nil, err
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if err := makePrivate(path); err != nil {
		return nil, err
	}
	wr, err := sql.Open("sqlite", dsn(path, true))
	if err != nil {
		return nil, err
	}
	wr.SetMaxOpenConns(1)
	rd, err := sql.Open("sqlite", dsn(path, false))
	if err != nil {
		wr.Close()
		return nil, err
	}
	rd.SetMaxOpenConns(readConns)

	d := &DB{rd: rd, wr: wr, jobs: make(chan job), closing: make(chan struct{}), done: make(chan struct{})}
	go d.writer()
	if err := d.write(ctx, migrate); err != nil {
		d.Close()
		return nil, fmt.Errorf("meta: migrate %s: %w", path, err)
	}
	return d, nil
}

// makePrivate creates the database file if needed and makes it (and any
// leftover WAL/SHM files) readable by the owner only: it holds the whole file
// tree and where every segment lives. SQLite gives the WAL and SHM files the
// mode of the database file when it creates them.
func makePrivate(path string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	f.Close()
	for _, p := range []string{path, path + "-wal", path + "-shm"} {
		if err := os.Chmod(p, 0o600); err != nil && p == path {
			return err
		}
	}
	return nil
}

func dsn(path string, writer bool) string {
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "synchronous(NORMAL)")
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", busyTimeoutMS))
	q.Add("_pragma", "foreign_keys(1)")
	if writer {
		// Take the write lock at BEGIN so another process (upload while a
		// mount runs) waits on busy_timeout instead of failing a lock upgrade.
		q.Set("_txlock", "immediate")
	} else {
		q.Add("_pragma", "query_only(1)")
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: q.Encode()}
	return u.String()
}

func migrate(tx *sql.Tx) error {
	var v int
	if err := tx.QueryRow("PRAGMA user_version").Scan(&v); err != nil {
		return err
	}
	if v > len(migrations) {
		return fmt.Errorf("database schema v%d is newer than this binary (v%d)", v, len(migrations))
	}
	for ; v < len(migrations); v++ {
		if _, err := tx.Exec(migrations[v]); err != nil {
			return fmt.Errorf("migration %d: %w", v+1, err)
		}
	}
	_, err := tx.Exec(fmt.Sprintf("PRAGMA user_version = %d", len(migrations)))
	return err
}

// Close stops the writer (after its current job) and closes the database.
func (d *DB) Close() error {
	d.once.Do(func() { close(d.closing) })
	<-d.done
	return errors.Join(d.rd.Close(), d.wr.Close())
}

func (d *DB) writer() {
	defer close(d.done)
	for {
		select {
		case <-d.closing:
			return
		case j := <-d.jobs:
			j.res <- runTx(j.ctx, d.wr, j.fn)
		}
	}
}

func runTx(ctx context.Context, db *sql.DB, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

// write runs fn in a transaction on the writer goroutine.
func (d *DB) write(ctx context.Context, fn func(*sql.Tx) error) error {
	j := job{ctx: ctx, fn: fn, res: make(chan error, 1)}
	select {
	case d.jobs <- j:
	case <-d.closing:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	return <-j.res // an accepted job always finishes; ctx is honored inside runTx
}

func nowNS() int64 { return time.Now().UnixNano() }

func validName(name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
		return fmt.Errorf("%w: name %q", ErrInvalid, name)
	}
	return nil
}
