# tgfuse

Telegram as a disk. tgfuse stores your files as segments in a private Telegram channel and mounts them as a normal folder you can read from and copy into.
Many bots work in parallel for speed, and seeking is fast, so Plex and Jellyfin can stream straight from it.

## Build

Needs Go 1.27 or newer (see `go.mod`).

```sh
make build      # builds bin/tgfuse
make install    # or: installs tgfuse into your Go bin directory
make check      # vet + race tests + build (run before committing)
```

Without `make`: `go build -o bin/tgfuse ./cmd/tgfuse`.

### Platforms

| OS | Status | You need |
|----|--------|----------|
| Linux | builds (amd64, arm64) | `fusermount3` or `fusermount` (the `fuse3` package on most distros) and `/dev/fuse` |
| macOS | builds (arm64) | [macFUSE](https://macfuse.github.io/) (tgfuse looks for `mount_macfuse` or `mount_osxfuse`) |
| Windows | **not supported**: go-fuse does not build there | untested idea: run the Linux build inside WSL2 |

Cross-compile for another machine, e.g. a Linux server from a Mac:

```sh
GOOS=linux GOARCH=amd64 go build -o bin/tgfuse-linux ./cmd/tgfuse
```

## Setup

1. Create a private channel and several bots with [@BotFather](https://t.me/BotFather). Make every bot an admin of the channel.
2. Get an `api_id` and `api_hash` at [my.telegram.org](https://my.telegram.org).
3. `cp tgfuse.example.toml tgfuse.toml && chmod 600 tgfuse.toml`, then fill it in:

```toml
api_id = 123456
api_hash = "..."
channel_id = -1001234567890
cache_dir = "/home/you/.cache/tgfuse"
# max_speed = 10   # optional, MiB/s per bot, upload and download each; absent = unlimited
# cache_max_gb = 5 # optional, disk cache limit in GiB; absent = 10% of free space
# cache_max_age_hours = 6 # optional, cached blocks expire this long after being stored; 0 = never
# encryption_key = "64 hex characters"  # optional, encrypts files stored from now on; see "Encryption"
# serve_host = "127.0.0.1" # optional, `tgfuse serve` address; non-loopback needs serve_user and serve_password
# serve_port = 8384        # optional
# serve_user = "me"        # optional with the default host; set both user and password together
# serve_password = "..."   # at least 12 characters

[[bots]]
token = ["111111:AAAA...", "222222:BBBB..."]   # more bots = more speed
```

4. Check the bots: `tgfuse bots test`

## Help menu (`tgfuse -h`)

```
A FUSE filesystem backed by Telegram

Usage:
  tgfuse [flags]
  tgfuse [command]

Available Commands:
  bots        Manage and check the configured bots
  completion  Generate the autocompletion script for the specified shell
  download    Download a file with all bots (resumes a partial output, verifies SHA-256)
  help        Help about any command
  info        Show the total file count and size stored
  mkdir       Create a directory (and missing parents); database only
  mount       Mount the stored files (-o allow_other,uid=N,gid=N,ro)
  mv          Rename or move a file or directory; database only
  ncdu        Browse what takes space, like ncdu (reads the database only)
  rm          Delete a file or an empty directory (-r: a directory with everything in it); Telegram messages are removed in the background
  serve       Serve the stored files over WebDAV (read, rename, move, new folders, delete; no upload) (serve_host/serve_port in the config; for OpenList etc.)
  stats       Show a running mount's cache hits and misses, hedged reads and per-bot speed
  umount      Unmount a folder mounted by `tgfuse mount`
  upload      Upload a file or a whole folder (resumable, segments spread over all bots)

Flags:
  -c, --config string   path to the TOML config file (default "tgfuse.toml")
  -h, --help            help for tgfuse

Use "tgfuse [command] --help" for more information about a command.
```

## Commands

```
tgfuse bots test                              # log in every bot, upload/read back/delete a test segment
tgfuse upload   <local file or folder> <remote path>    # resumable, segments spread over all bots; a folder uploads 4 files at once (-j N, 1-32)
tgfuse download <remote path> <local file>    # resumes a partial file, verifies SHA-256
tgfuse mount    <folder> [-o opts]            # opts: allow_other, uid=N, gid=N, ro (comma separated or repeated)
tgfuse umount   <folder>
tgfuse serve                                  # WebDAV: read, rename, move, mkdir, delete for OpenList etc.; see "Serving over WebDAV"
tgfuse ncdu     [remote path]                 # browse what takes space (arrows, enter, s = sort, q = quit); plain list when piped
tgfuse mkdir    <remote path>                 # creates missing parents too
tgfuse mv       <old> <new>                   # rename or move a file or directory
tgfuse rm       [-r] [-y] <remote path>       # file or empty directory; -r deletes a whole directory (asks first, -y skips the question); Telegram messages are removed in the background
tgfuse stats                                  # live view (Ctrl-C to quit): cache hits/misses, hedged reads, per-bot speed
tgfuse info                                   # total file count and size stored
tgfuse completion bash|zsh|fish|powershell    # shell autocompletion script
```

Every command takes `-c, --config <file>` (default `tgfuse.toml`).

## Using the mount

The mount is read-write: you can copy files in, make folders, rename and delete, from a file manager or the shell.

```
cp movie.mkv /mnt/tg/            # copy in; keeps the name
mkdir /mnt/tg/movies             # new folder
mv /mnt/tg/movie.mkv /mnt/tg/movies/
rm /mnt/tg/old.mkv
```

- **Copying in:** the bytes go to a staging file in `<cache_dir>/staging` (on disk, not in RAM; you need free space equal to the file). When the program closes the file, `cp` returns and the upload runs in the background with the same code as `tgfuse upload` (segments, SHA-256, read-back check). The file shows up in `ls` once it is fully stored, and the mount prints `stored "name"`. One staged file uploads at a time.
- **Interrupted:** staged files that were closed but not uploaded (Ctrl-C, crash, network failure) stay in the staging folder and are retried at the next `tgfuse mount`. A file whose writer never closed it is dropped.
- **`mv` into the mount from another disk** copies, then deletes your original as soon as the copy returns, before the upload is done. Until `stored` appears, the staged file is the only copy. `cp` and delete by hand if that worries you.
- **Nothing is replaced.** Copying or moving onto an existing name fails (`File exists`), and existing files cannot be opened for writing, appended to or truncated. Delete first.
- Moving inside the mount is only a rename in the database, however big the file. Deleting removes the Telegram messages in the background.
- Not supported: symlinks, hard links, device nodes, extended attributes. `-o ro` makes the whole mount read-only.
- You can still use `tgfuse upload` while a mount is running; the file appears about 2 seconds after it finishes.

## Uploading a folder

`tgfuse upload ~/Movies /Movies` stores every file under `~/Movies` as `/Movies/...`, keeping the sub-folders (empty ones too). Use `/` as the remote path to put the folder's contents in the root.

- It uploads 4 files at once by default; a finished file frees its place for the next one, so 10 files run as 4, then keep 4 busy until the last ones finish. `-j 8` changes the number (1 to 32). Every file still spreads its segments over all bots, so more files at once helps mostly when you have several bots.
- A file already stored under that name is skipped, so you can run the same command again after an interruption (Ctrl-C, network failure) and it continues. Half-uploaded files resume where they stopped.
- One failing file does not stop the others: the failures are listed at the end and the exit code is non-zero.
- Symlinks and other non-regular files are skipped and named in the output.
- The progress line counts the whole folder.

## Serving over WebDAV

`tgfuse serve` lets a program that cannot use the FUSE mount (OpenList, a media server) read the library over WebDAV. It reads (`GET`, `HEAD`, `OPTIONS`, `PROPFIND`), renames or moves files and folders (`MOVE`, database only, never replaces an existing name), makes folders (`MKCOL`) and deletes a file or a folder with everything inside it (`DELETE`, like `tgfuse rm -r` but without asking: it leaves the listing at once and the Telegram messages are removed in the background, so it cannot be undone). Upload (`PUT`) is not supported. It lists from the database, and reads files through read-ahead and a RAM-only cache (256 MiB; it never uses `cache_dir`, so nothing is kept after it stops). Only one of `serve` and `mount` can run at a time.

- Opening a folder address in a browser (for example `http://127.0.0.1:8384/`) shows a plain listing of its files and sub-folders; a file address downloads the file. Same login and access rules as everything else.
- By default it listens on `127.0.0.1:8384`: this machine only, and requests must name a loopback host.
- `serve_host` can be any IP address you give it, for example the Docker bridge address so a container can reach it (`docker inspect -f '{{range .NetworkSettings.Networks}}{{.Gateway}}{{end}}' <container>`). A host that is not loopback requires `serve_user` and `serve_password` (12+ characters). The login travels unencrypted over HTTP: use it only on a trusted network, or behind a TLS proxy that sends `Host: 127.0.0.1:<port>` upstream if the server itself stays on loopback.
- Failed logins are limited to about one per second, at most 8 waiting; open connections are capped at 128.
- One login opens the whole library. To share with other people, put OpenList (which has its own accounts and share links) in front, and do not expose `serve` itself.

## Encryption

Without a key, files are stored in Telegram as they are: anyone who can read the channel (Telegram included) can read them. Set `encryption_key` (64 hex characters, for example `openssl rand -hex 32`) and every file stored from then on is encrypted with AES-256-CTR before it leaves your machine.

- File names and folders never go to Telegram; they live only in the local database.
- Files stored earlier stay as they are and keep working. A file remembers whether it is encrypted and which key, so mixed libraries are fine. To encrypt an old file, download it, `rm` it and upload it again.
- **Keep the key safe. Losing it loses every file encrypted with it; there is no recovery.** Do not change it: files made with the old key stop opening (`mount` answers "permission denied", `download` says which key is missing) until the old key is back.
- Encrypted files are the same size as the originals, so seeking and read-ahead work unchanged.
- CTR hides the contents but does not detect tampering: someone able to edit messages in the channel could flip bits in a streamed file. `download` checks SHA-256 and catches that.
- The local disk cache and staging folder hold the plain bytes (they are on your machine, mode 0600). Put `cache_dir` on an encrypted disk if that matters.

## Cache

- Blocks you read are kept in memory (256 MiB) and on disk under `cache_dir`. The head and tail of every file you open are pinned so seeking stays fast.
- The disk cache is limited by `cache_max_gb`, or 10% of the drive's free space when it is not set. The least recently used blocks go first.
- Blocks expire `cache_max_age_hours` (default 6) after they were stored, counted from when they were stored, not last used. `0` turns that off.
- The staging folder is not part of the cache limit.
- `tgfuse serve` does not use any of this: it keeps blocks in RAM only (256 MiB), with no disk cache, no pinned head and tail, and a smaller read-ahead (64 MiB). `cache_max_gb` and `cache_max_age_hours` apply to `mount` only.
- A mount normally sits near 400 MB of RAM while streaming: the memory cache plus read-ahead buffers.

## Good to know

- Other users or Docker: mount with `-o allow_other` (needs `user_allow_other` in `/etc/fuse.conf`).
- The file list lives in `~/.local/share/tgfuse/tgfuse.db`. Back it up; the cache is disposable, but the staging folder holds files not yet uploaded.
- `max_speed` caps each bot separately for upload and download, so 4 bots at 10 give up to 40 MiB/s each way. Reads served from the cache are not limited.
- `tgfuse stats` refreshes every second until you press Ctrl-C. It works for a running `mount` or `serve`.
- A download writes to `<name>.part` and a small `<name>.part.id` next to it. Only a `.part` that has its matching `.part.id` is resumed; any other file with that name is refused and left alone.
- A file written through the mount that can never be stored (its name was taken meanwhile, or its folder is gone) is moved to `<cache_dir>/staging/rejected/` with a message, not retried and not deleted.
- Put `serve_*` and the other top-level keys above the first `[[bots]]` line in the config: TOML gives every key after it to that bot.
