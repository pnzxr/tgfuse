package meta

// migrations[i] upgrades the schema from user_version i to i+1. Append only;
// never edit a shipped entry.
var migrations = []string{
	`
CREATE TABLE inodes (
	id       INTEGER PRIMARY KEY,
	parent_id INTEGER NOT NULL,           -- 0 only for the root
	name     TEXT    NOT NULL,
	is_dir   INTEGER NOT NULL,
	mtime_ns INTEGER NOT NULL
);
-- Serves Lookup/List and enforces unique names per directory.
CREATE UNIQUE INDEX inodes_parent_name ON inodes(parent_id, name);
INSERT INTO inodes(id, parent_id, name, is_dir, mtime_ns)
	VALUES (1, 0, '', 1, CAST(strftime('%s','now') AS INTEGER) * 1000000000);

CREATE TABLE files (
	inode_id     INTEGER PRIMARY KEY REFERENCES inodes(id) ON DELETE CASCADE,
	size         INTEGER NOT NULL,
	segment_size INTEGER NOT NULL          -- fixed at creation: defaults may change later
);

-- channel_id + message_id locate the document (never file_id: it is per-bot).
-- Both stay 0 until the segment is committed.
CREATE TABLE segments (
	inode_id   INTEGER NOT NULL REFERENCES files(inode_id) ON DELETE CASCADE,
	idx        INTEGER NOT NULL,
	size       INTEGER NOT NULL,
	state      TEXT    NOT NULL CHECK (state IN ('pending','uploading','committed','failed')),
	channel_id INTEGER NOT NULL DEFAULT 0,
	message_id INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (inode_id, idx)
) WITHOUT ROWID;

-- Reserved for crash recovery; nothing reads or writes it yet.
CREATE TABLE journal (
	id       INTEGER PRIMARY KEY AUTOINCREMENT,
	ts_ns    INTEGER NOT NULL,
	op       TEXT    NOT NULL,
	inode_id INTEGER,
	payload  BLOB
);
`, `
-- ready = 0 hides a file (Get/Lookup/List) until Finish: every segment committed.
ALTER TABLE files ADD COLUMN uuid TEXT NOT NULL DEFAULT '';
ALTER TABLE files ADD COLUMN ready INTEGER NOT NULL DEFAULT 1;
ALTER TABLE segments ADD COLUMN sha256 BLOB;
`, `
-- Telegram messages of deleted files, removed in the background. A row is
-- written in the same transaction that deletes the inode, so a crash can
-- leave messages to clean up but never forgets them.
CREATE TABLE tombstones (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	channel_id INTEGER NOT NULL,
	message_id INTEGER NOT NULL,
	deleted_ns INTEGER NOT NULL
);
`, `
-- Reserved for crash recovery in the first schema; nothing ever used it.
DROP TABLE journal;
`, `
-- Encrypted files: the nonce of the file's keystream and a fingerprint of the
-- key it was written with. NULL for files stored in the clear.
ALTER TABLE files ADD COLUMN enc_nonce BLOB;
ALTER TABLE files ADD COLUMN key_id BLOB;
`,
}
