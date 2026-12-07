# gotd/td API notes for tgfuse

Source of truth: the actual module source read from the Go module cache.

```
module:    github.com/gotd/td
version:   v0.175.0  (latest at the time of writing, Dec 2026)
cache dir: $(go env GOMODCACHE)/github.com/gotd/td@v0.175.0
```

Conventions used below:

- Every claim marked **VERIFIED** was checked against the source, with the
  file (path relative to the module root) and line number where possible.
  Verified means "this is how the library really works at v0.175.0" — not
  necessarily that live Telegram behaviour matches (see UNVERIFIEDs).
- **UNVERIFIED** marks things that must be confirmed by running against the
  real API (step 3 PoC / step 6), or official limits we have not yet
  re-checked.

---

## 1. Bot login

**VERIFIED**

- `telegram.NewClient(appID int, appHash string, opt Options) *Client`
  — `telegram/client.go:248`. Unstarted client; nothing happens on the
  network until `Run`.
- `(c *Client) Run(ctx context.Context, f func(ctx context.Context) error) error`
  — `telegram/connect.go:218`. Connects, starts the connection loop, invokes
  `f`, returns on `f` finishing or `ctx` cancellation.
- `(c *Client) Auth() *auth.Client` — `telegram/auth.go:9`.
  Built with the client's own `tg.Invoker`, appID and appHash.
- **Bot login in one call:**
  `(*auth.Client) Bot(ctx context.Context, token string) (*tg.AuthAuthorization, error)`
  — `telegram/auth/bot.go:12`.
  It sends `auth.importBotAuthorization` with
  `tg.AuthImportBotAuthorizationRequest{APIID, APIHash, BotAuthToken: token}`
  and checks the result. No phone, code or TOS steps for bots.
  Typical shape:

  ```go
  client := telegram.NewClient(appID, appHash, telegram.Options{
      SessionStorage: &session.FileStorage{Path: sessPath},
      NoUpdates:      true,
  })
  err := client.Run(ctx, func(ctx context.Context) error {
      _, err := client.Auth().Bot(ctx, token)
      return err
  })
  ```

- User-auth methods exist but we do not need them: `Status`
  (`telegram/auth/status.go:20`), `IfNecessary(flow)` (`status.go:36`),
  `SignIn(phone, code, codeHash)` (`user.go:187`), `Password` (`user.go:44`),
  `AcceptTOS` (`user.go:207`).
- Session persistence:
  - `session.FileStorage{Path string}` — `session/storage_file.go:13`.
    Implements `SessionStorage`; `LoadSession` returns `session.ErrNotFound`
    when the file does not exist.
  - `session.StorageMemory` — `session/storage_mem.go`, memory-only.
  - `Options.SessionStorage SessionStorage` — `telegram/options.go:132`.
    If nil, the session is **not persisted** (no load/save), so the client
    re-authenticates from scratch on every start — always pass a
    per-bot `FileStorage` with a unique path.
  - Sessions are re-saved automatically on auth/self changes:
    `(*Client) saveSession` — `telegram/session.go:283`.
  - Compatibility aliases: `telegram.SessionStorage` and
    `telegram.FileSessionStorage` — `telegram/compat.go:8-12`.

**UNVERIFIED**

- None for login itself; the flow is settled library API. (Live login will
  simply be exercised in step 6.)

---

## 2. Resolving the private channel

Config carries only `channel_id` (per AGENTS.md there is no access-hash
setting). To address the channel we need `tg.InputChannel{ChannelID, AccessHash}`
or `tg.InputPeerChannel{ChannelID, AccessHash}`; the access hash must come
from Telegram because we are a member of the channel.

**VERIFIED**

- `tg.InputChannel{ChannelID int64, AccessHash int64}` —
  `tg/tl_input_channel_gen.go:140`.
- `tg.InputPeerChannel{ChannelID int64, AccessHash int64}` —
  `tg/tl_input_peer_gen.go:542`.
- `tg.Channel` (the resolved chat object) has `ID int64` and
  `AccessHash int64` — `tg/tl_chat_gen.go:1031`.
- The RPC that resolves by membership:
  `tg.ChannelsGetChannelsRequest{ID []tg.InputChannelClass}` —
  `tg/tl_channels_get_channels_gen.go:41`,
  method `(*tg.Client) ChannelsGetChannels(ctx, id) (MessagesChatsClass, error)`
  — same file `:204`. Call it with `&tg.InputChannel{ChannelID: id}`
  (zero access hash); find the `*tg.Channel` in `GetChats()` whose `ID`
  matches, and take its `AccessHash`.
- gotd's own peers manager uses exactly this mechanism:
  `(*Manager) getChannel` — `telegram/peers/query.go:146` (cache lookup,
  then) → `updateChannel` — `query.go:158` → `ChannelsGetChannels` with the
  caller's `InputChannelClass` (zero-hash input allowed).
- Public manager API, if we want it:
  - `peers.Options{...}.Build(api *tg.Client) *Manager` —
    `telegram/peers/options.go:42` (defaults: in-memory storage + cache,
    `InmemoryCache` keeps every peer forever).
  - `(*Manager) GetChannel(ctx, p tg.InputChannelClass) (Channel, error)` —
    `telegram/peers/channel.go:28`.
  - `(*Manager) ResolveChannelID(ctx, id int64) (Channel, error)` —
    `telegram/peers/id.go:56` (checks the manager's storage first).
  - `Channel.InputPeer() tg.InputPeerClass` — `peers/channel.go:86`;
    `Channel.InputChannel() tg.InputChannelClass` — `peers/channel.go:175`;
    `Channel.Raw() *tg.Channel`, `Channel.ID() int64`.
- **Caution:** the `peers` package doc says it is "completely experimental
  and still WIP. API and behavior may be changed dramatically" —
  `telegram/peers/peers.go:1-5`. For tgfuse I lean towards the direct
  `ChannelsGetChannels` call and our own tiny cache (a handful of
  resolved-peers per run), to avoid depending on the experimental API.

**UNVERIFIED**

- That a **zero access hash** in `channels.getChannels` resolves a private
  channel purely from bot membership. gotd's own code relies on it, but we
  must confirm with a real bot in step 6 (bot must have been added to the
  channel). Fallback if it fails: look the channel up in
  `messages.getDialogs`/`messages.getChats` (not yet read in detail).

---

## 3. Uploading a 1.5 GB file from a reader

**VERIFIED**

- `uploader.NewUploader(rpc Client) *Uploader` —
  `telegram/uploader/uploader.go:31`. The `Client` interface needs only
  `UploadSaveFilePart` + `UploadSaveBigFilePart` (`uploader/client.go`),
  which `*tg.Client` (= `client.API()`) satisfies.
- Build the upload object directly from a reader:
  `upload.NewUpload(name string, from io.Reader, total int64) *Upload` —
  `telegram/uploader/upload.go:15`. `total = -1` means unknown size
  (forces the big-file path with unknown part count).
- `(*Uploader) Upload(ctx, upload *Upload) (tg.InputFileClass, error)` —
  `telegram/uploader/uploader.go`. Returns:
  - `*tg.InputFile` (files ≤ 10 MB; includes MD5 checksum), or
  - `*tg.InputFileBig` (files > 10 MB; no checksum).
  Both implement `tg.InputFileClass` (`tg/tl_input_file_gen.go:287`).
- Thresholds/limits (constants in `telegram/uploader/part.go`,
  re-exported official ones in `constant/uploads.go`):
  - `bigFileLimit` = `constant.UploadMaxSmallSize` = 10 MiB
    (`part.go:16`, `constant/uploads.go:9`).
  - Part count cap: `constant.UploadMaxParts` = **3999**
    (`part.go:19`, `constant/uploads.go:13`).
  - Max part size: `constant.UploadMaxPartSize` = **524288 (512 KiB)**
    (`constant/uploads.go:21`).
  - Part size rules (`checkPartSize`, `part.go:44`): must be divisible by
    1024, and 524288 must be divisible by the part size. Our 512 KiB
    default satisfies this.
  - Auto part size (`computePartSize`, `part.go:65`): 128 KiB for
    small files, 512 KiB (`MaximumPartSize`) for big files or unknown size.
    A 1.5 GB file = 3000 parts at 512 KiB ≤ 3999 — **fits**. VERIFIED
    arithmetic.
- `WithPartSize(int)` (disables auto sizing; must satisfy the rules) and
  `WithThreads(int)` (concurrent parts in flight) —
  `telegram/uploader/uploader.go`.
- Mechanics of the upload loop (`uploader/big.go`):
  - Per part: `tg.UploadSaveBigFilePartRequest{FileID, FilePart,
    FileTotalParts, Bytes}` (`big.go:30`). Parts may be sent in any order;
    the source reader is kept at most one part ahead of the senders
    (`big.go:65`), so memory stays bounded by `threads * partSize`.
  - **FloodWait is retried automatically inside `uploadPart`**
    (`big.go:24-46`): on a FloodWait error it waits (via the tgerr helper)
    and re-sends the same part.
- File-based conveniences (not needed for our reader-based flow, but
  useful for `upload` from a path): `FromFile(ctx, f File)`,
  `FromPath(ctx, path)` — `telegram/uploader/helpers.go`; `FromFile` does
  **not** close the file.
- **Important for speed:** `(*telegram.Client).Uploader()` —
  `telegram/upload.go:31`. This uploader sends through a **pool of
  `Options.UploadPoolSize` connections** (default 8, `upload.go`:
  `defaultUploadPoolSize = 8`) to the media-only DC addresses. The source
  comment reports about 42 MiB/s through regular addresses vs 51 MiB/s
  with 8 connections / 55 MiB/s with 16 on media-only ones. An uploader
  built over `client.API()` runs over the single primary connection and
  keeps only 1 MiB in flight to avoid transport error -429. Use
  `client.Uploader()`, not `uploader.NewUploader(client.API())`.

**UNVERIFIED**

- Bot accounts uploading a 1.5 GB document via MTProto (the Bot API limits
  — 50 MB send / 20 MB download — apply to the HTTP Bot API; MTProto bots
  are believed to share the user limit, but our 2000 MiB segment cap from
  AGENTS.md and the 1.5 GB PoC file both need a **live measurement**
  in step 3).
- Whether `Options.UploadPoolSize` should stay at gotd's default of 8 or
  be raised toward our "4 conns per bot" design — measure in the PoC.

---

## 4. Sending the document and getting the message ID

**VERIFIED**

- Request: `tg.MessagesSendMediaRequest` —
  `tg/tl_messages_send_media_gen.go:38`. Fields we use: `Peer
  (tg.InputPeerClass)`, `Media (tg.InputMediaClass)`, `Message string`
  (caption), `RandomID int64`; plus `Silent/Background` flags and
  `Entities` for the caption if needed.
- Method: `(*tg.Client) MessagesSendMedia(ctx, request)
  (tg.UpdatesClass, error)` — `tg/tl_messages_send_media_gen.go:1211`.
- Media payload for a freshly uploaded file:
  `tg.InputMediaUploadedDocument` — `tg/tl_input_media_gen.go:1243`.
  Fields: `File tg.InputFileClass` (the `*tg.InputFileBig` from §3),
  `MimeType string`, `Attributes []tg.DocumentAttributeClass`
  (empty slice is fine for a plain document; `ForceFile` flag forces
  document send even for media-like files).
  (For attaching an *already stored* document, e.g. re-sends:
  `tg.InputMediaDocument{ID tg.InputDocumentClass}` —
  `tg/tl_input_media_gen.go:1872`.)
- `RandomID`: must be non-zero and unique per resend attempt (dedup).
  Helper: `(*telegram.Client) RandInt64() (int64, error)` —
  `telegram/rand_int64.go:8`.
- **Extracting the message ID from the send response** — dedicated helper
  package `telegram/message/unpack`:
  - `unpack.MessageID(u tg.UpdatesClass, err error) (int, error)` —
    `telegram/message/unpack/message.go:73`.
  - `unpack.MessageClass(u, err) (tg.MessageClass, error)` —
    `message.go:22`: normalises `UpdateShort*` variants (via internal
    `upconv`), `tg.Updates` and `tg.UpdatesCombined`, then picks the
    message out of `UpdateNewMessage` / `UpdateNewChannelMessage`
    (`message.go:10`).
  - `unpack.Message(u, err) (*tg.Message, error)` — `message.go:58`.
  - Note: if the response contains no message update, `MessageID` returns
    a "bad updates result" error. For a bot posting into a channel the
    response normally contains `UpdateNewChannelMessage` — confirm live.
- What we get back (`*tg.Message` fields we care about):
  message id is `ID int` — `tg/tl_message_gen.go:45`;
  media is `*tg.MessageMediaDocument{Document tg.DocumentClass}` —
  `tg/tl_message_media_gen.go:981`;
  document metadata: `tg.Document{ID int64, AccessHash int64,
  FileReference []byte, Size int64, MimeType string}` —
  `tg/tl_document_gen.go:173`.
  → Save `ID`, `AccessHash`, `FileReference`, `Size` into SQLite at
  upload time; the location for later downloads (§5) is built from them.

**UNVERIFIED**

- Admin rights required to post into the channel as a bot (a bot generally
  needs to be an admin), and the exact RPC error when missing — live test.
- Confirmation that the send response reliably contains an
  `UpdateNewChannelMessage` for bot channel posts (affects the unpack
  helper).

---

## 5. Downloading a byte range

**VERIFIED**

- `downloader.NewDownloader() *Downloader` — `telegram/downloader/
  downloader.go:37`. Default part size 512 KiB (`defaultPartSize`,
  `downloader.go:35`). `WithPartSize(int)` requires divisibility by 4 KiB.
- `(*Downloader) Download(rpc Client, location tg.InputFileLocationClass)
  *Builder` — `downloader.go:82` (creates a "master" schema with
  `precise: true`).
- Builder knobs (`telegram/downloader/builder.go`):
  - `WithThreads(int)` — `:54` (parallel part fetch),
  - `WithVerify(bool)` — `:92` (hash-based verification via
    `upload.getFileHashes`),
  - `WithOffset(offset int64)` — `:108`,
  - `WithSize(size int64)` — `:116`,
  - `WithProgress(ProgressFunc)` — `:124`,
  - write the data: `Stream(ctx, io.Writer)` — `:263`
    (sequential, from the offset to EOF), `Parallel(ctx, io.WriterAt)` —
    `:280` (writes at matching file offsets), `ToPath(ctx, path)` — `:302`
    (keeps existing content before the offset).
- **Offset rules** (`validate()`, `builder.go:131`):
  - offset ≥ 0 and divisible by 4 KiB (`offsetAlign = 4*1024`,
    `builder.go:180`);
  - if a custom `WithPartSize` was set, offset must also be divisible by
    the part size, **unless** `WithVerify(true)` is used — then only 4 KiB
    alignment is required: the containing hash window is downloaded whole
    and the prefix before the offset is dropped (`reader.go:87-105`).
- **`WithSize` is the total file size, not the range length** (doc,
  `builder.go:116`): it stops part requests at EOF instead of probing.
  So a byte range `[off, off+n)` is: `WithOffset(off)` + `WithSize(fileSize)`
  + `Stream` while reading exactly `n` bytes (e.g. `io.CopyN`) and stopping
  the context. There is no "length" option on the builder.
- Raw RPC if we need it: `tg.UploadGetFileRequest{Precise bool /
  SetPrecise, CdnSupported, Offset int, Limit int, Location
  tg.InputFileLocationClass}` — `tg/tl_upload_get_file_gen.go:38`.
  The downloader issues it in `master.Chunk` — `telegram/downloader/
  master.go:91-100`, setting `CDNSupported` and `Precise =
  precise && needPrecise(offset, limit)`.
- **Alignment rules**, documented in the source (`master.go:125-149`):
  - Without the `precise` flag: offset and limit must be divisible by
    4 KiB, 1 MiB must be divisible by the limit, and a request must not
    cross a 1 MiB boundary (`partAlign = 4096`, `partWindow = 1 MiB`).
  - gotd sets `precise=1` automatically for requests that break these
    rules (`needPrecise`, `master.go:142`), so byte-exact arbitrary ranges
    work through the downloader. Our 512 KiB part size is 4 KiB-aligned
    and divides 1 MiB — well-behaved.
- Document location: `tg.InputDocumentFileLocation{ID int64,
  AccessHash int64, FileReference []byte, ThumbSize string}` —
  `tg/tl_input_file_location_gen.go:425`. Build from the values stored at
  upload time (§4).
- File references can expire (FILE_REFERENCE_* errors). gotd support:
  - `downloader.IsFileReferenceError(err)` — `telegram/downloader/
    refresh.go:26`;
  - `Builder.WithRefresh(refresh RefreshFunc)` — `refresh.go:77` (on a
    refreshable location, refetches and continues from the same offset;
    concurrent-safe; at most 3 retries per the doc);
  - `fileref.Message(api, peer, msgID, loc) downloader.RefreshFunc` —
    `telegram/downloader/fileref/fileref.go:40` — refetches the message by
    (peer, msgID) to rebuild a fresh location. This works because we store
    channel_id + message_id.
- The full `downloader.Client` interface needs CDN RPCs
  (`downloader/client.go`); a bare `*tg.Client` satisfies only
  `UploadGetFile` + `UploadGetFileHashes`. Use
  `(*telegram.Client) Downloader()` — `telegram/download.go:136` — which
  wires CDN support (`Options.AllowCDN`, `telegram/options.go:59`) and
  per-client config; it carries no Scheduler by default.

**UNVERIFIED**

- Live behaviour of `precise=1` byte-exact ranging for documents sent by
  bots (code-verified, protocol-level confirmation pending) → PoC test.
- Whether Telegram actually serves our channel documents via CDN at all
  (private channels/bots may not be eligible; the downloader handles both
  paths, so this is informational).

---

## 6. FloodWait handling

**VERIFIED**

- `tgerr` helpers (package `github.com/gotd/td/tgerr`):
  - `tgerr.AsFloodWait(err) (time.Duration, bool)` —
    `tgerr/flood_wait.go:30` — returns the wait in seconds when the error
    is `FLOOD_WAIT` or `FLOOD_PREMIUM_WAIT`
    (`ErrFloodWait = "FLOOD_WAIT"`, `ErrPremiumFloodWait =
    "FLOOD_PREMIUM_WAIT"`, list in `FloodWaitErrors`).
  - `tgerr.FloodWait(ctx, err) (bool, error)` — same file — **sleeps**
    wait+1s if it is a flood error, then returns `(true, err)`.
  - RPC error typing: `tgerr.As(err) (*tgerr.Error, bool)` —
    `tgerr/error.go:131`; `AsType(:123)`, `Is(:139)`, `IsType(:34)`,
    `IsCode(:42)`; `tgerr.Is(err, tg.ErrTimeout)` pattern used in gotd.
  - Re-exports: `telegram.ErrFloodWait`, `telegram.AsFloodWait` —
    `telegram/flood_wait.go:8-18`.
- **The raw API does NOT retry FloodWait for you.** `*tg.Client` is a thin
  wrapper over an `Invoker` (`tg/tl_client_gen.go:45-55`). The
  `telegram.Client` layer (`telegram/invoke.go`) handles *hardware-style*
  errors only: DC migrations (`invokeDirect`, `:56`), dead-connection
  retries (`invokeConn`), request-timeout resends — not FloodWait.
- Places where gotd *does* handle FloodWait automatically:
  - uploader part loop: `telegram/uploader/big.go:24-46` — waits and
    re-sends the same part, transparently;
  - downloader request loop: `telegram/downloader/retry.go:56-95` —
    sleeps via `tgerr.FloodWait`, reports a backoff event to the
    Scheduler (shrinks its window), retries; network timeouts are retried
    a bounded number of times.
- **Consequence for tgfuse:** our `internal/pool` must own FloodWait
  policy (per AGENTS.md: halve the in-flight limit on FloodWait, park the
  bot for the wait, recover slowly). For upload/download the libraries
  absorb the retry internally, but our pool still has to *detect* that a
  bot was throttled (wrap the calls, inspect errors with
  `tgerr.AsFloodWait`) to tune that bot's concurrency — otherwise we would
  keep hammering the same throttled bot unknowingly. Non-file RPCs
  (deletes, getChannels, chat lookups...) get no protection at all and
  must be wrapped by the pool.

---

## 7. Several bot clients in one process

**VERIFIED**

- No process-global state in the client construction path: each
  `telegram.NewClient` builds its own connection manager, session pool,
  random source, config and logger (`telegram/client.go:248+`; no
  package-level vars in `client.go`/`device.go`).
- Multiple accounts in one process is a designed use case — gotd even
  ships an observability layer for it: package `telegram/fleet`
  ("observes many clients as one fleet: hundreds or thousands of accounts
  in a process") — `telegram/fleet/fleet.go:1-20`.
- Per-bot setup for tgfuse:
  - `telegram.Options{SessionStorage: &session.FileStorage{Path:
    <unique>}, NoUpdates: true, ...}` — `telegram/options.go:132` and
    `:47-50`. `NoUpdates` switches the connection to data-only mode
    (`manager.ConnModeData`, `client.go:253`); it is set automatically
    when no `UpdateHandler` is given (`options.go:317`).
  - Bots do not need a `DeviceConfig` (that is for user sessions;
    `device.go:12`).
  - Each bot's session file must be distinct (FileStorage locks only its
    own file) — plan: `~/.local/share/tgfuse/sessions/<index>.session`.
- Run each bot's client via its own `client.Run(ctx, ...)` goroutine;
  shutdown by cancelling a shared parent context.

**UNVERIFIED**

- Nothing structural. Capacity questions (how many separate auth keys /
  logins from one IP Telegram tolerates) are live-measurement territory
  for step 3/6.

---

## 8. Deleting messages

**VERIFIED**

- Channel case: `tg.ChannelsDeleteMessagesRequest{Channel
  tg.InputChannelClass, ID []int}` — `tg/tl_channels_delete_messages_gen.go:41`;
  method `(*tg.Client) ChannelsDeleteMessages(ctx, request)
  (*tg.MessagesAffectedMessages, error)` — same file `:236`.
  `Channel` needs ID + access hash from §2; IDs are `int`s (message IDs
  are `int` throughout).
- The generic `messages.deleteMessages` exists for non-channel peers —
  not our case (we only delete from the private channel).

**UNVERIFIED**

- Rights: a bot can delete its **own** recent channel posts (typical), but
  deleting other bots' messages requires the `DeleteMessages` admin right.
  Exact behaviour for our workload (many segments posted by the same bot)
  needs a live check in step 6.
- Max messages per `channels.deleteMessages` call (Telegram Desktop
  batches; commonly 100) — not checked against official docs/source;
  must be measured or looked up before implementing bulk deletes.

---

## What this means for tgfuse (cross-cutting)

- **ADR note (rule 4):** store `channel_id + message_id` per segment in
  SQLite, *plus* the `tg.Document` fields captured at upload time
  (document `ID`, `AccessHash`, `FileReference`, `Size`) to build
  `tg.InputDocumentFileLocation` for downloads. Never store `file_id`
  (per-bot). Even access hashes/file references can be re-derived from the
  stored (channel, msgID) pair via a getMessages-by-ID fetch
  (`fileref.Message` does this) — a nice self-healing property.
- **Bot login** is one RPC per token; sessions must be persisted per bot
  under `sessions/`, or every restart pays for the full handshake.
- **Speed mapping to our defaults** (internal/config/defaults.go):
  * 4 conns/bot ⇢ `Options.UploadPoolSize` (upload path uses an 8-conn
    pool by default; tune after the PoC) and the MTProto `PoolSize` for
    general RPCs;
  * 512 KiB parts ⇢ both upload (`WithPartSize`/auto) and download
    (default 512 KiB) part sizes align exactly;
  * read-ahead/head-tail pin ranges must be 4 KiB-aligned (or use
    `WithVerify(true)`) because of the `WithOffset` validation;
  * FloodWait backoff ×0.5 is **our** policy (only the low-level
    re-send-same-part retry is inside the library) — implement in
    internal/pool, not in transports.
- **Priority and parallelism:** uploads via `Client.Uploader()` and
  downloads via `Client.Downloader()` already exploit multiple
  connections and media-only DCs; gotd's downloader supports `WithThreads`
  for intra-download parallelism and an optional `Scheduler` — but we may
  not need its scheduler since our pool (step 11) does cross-bot job
  balancing.
---

## 9. Additions found while building the PoC (Step 3)

Read from the same v0.175.0 source while writing `internal/poc`. These were
used by `tgfuse poc up|down`; that proof of concept has been removed and its
gotd code now lives in `internal/tg`.

**VERIFIED**

- **Pool sizes:** `telegram.Options.UploadPoolSize int64` (default 8) and
  `Options.FilePoolSize int64` (default 4) — `telegram/options.go` (fields
  `UploadPoolSize`, `FilePoolSize`). Our "conns per bot" maps to both.
- **Uploader tuning:** `Client.Uploader()` returns an `*uploader.Uploader`
  whose `WithPartSize(int)` and `WithThreads(int)` return the same type, so
  `client.Uploader().WithPartSize(512<<10).WithThreads(conns*inflight)`
  works (`telegram/upload.go`, `telegram/uploader/uploader.go`).
- **Middleware (the only place FloodWait is visible):**
  `telegram.Middleware` / `telegram.MiddlewareFunc(func(next tg.Invoker)
  telegram.InvokeFunc)` with `InvokeFunc(ctx, bin.Encoder, bin.Decoder)
  error` — `telegram/middleware.go`. `Options.Middlewares` wrap the upload
  pool (`telegram/upload.go`: `chainMiddlewares(uploadInvoker…, c.mw…)`) and
  the file-download pool (`telegram/file_dc.go`: `chainMiddlewares(
  fileDCInvoker…, c.mw…)`). A middleware sees `FLOOD_WAIT` errors before the
  uploader/downloader retry loops swallow them (§6).
- **`(*telegram.Client).Download(loc) *downloader.Builder`** —
  `telegram/download.go`. Routes parts through `FileDC` (a cached pool of
  `FilePoolSize` connections on the media-only addresses, follows
  `FILE_MIGRATE`), `Stream` = one part at a time. Prefer it to
  `Downloader().Download(rpc, loc)`, which needs a hand-built
  `downloader.Client`.
- **Stopping a range exactly:** `reader.nextPlain` returns an empty block
  when `size > 0 && offset >= size`, and marks a block `end` when
  `offset+len >= size` (`telegram/downloader/reader.go`). So
  `WithOffset(off).WithSize(off+n).Stream(...)` requests exactly the parts of
  `[off, off+n)` and no more, if `off` and `n` are multiples of the part size.
  (§5 says `WithSize` is the file size; passing a range end instead is a use
  of the same code path, not a documented feature.)
- **Fetching a message by id:** `(*tg.Client).ChannelsGetMessages(ctx,
  &tg.ChannelsGetMessagesRequest{Channel, ID: []tg.InputMessageClass{
  &tg.InputMessageID{ID: n}}})`, then `res.AsModified()` and
  `GetMessages()` — as `fileref.Message` does
  (`telegram/downloader/fileref/fileref.go`). The document hangs off
  `msg.GetMedia()` → `*tg.MessageMediaDocument` → `GetDocument()` →
  `*tg.Document`; `doc.AsInputDocumentFileLocation("")` builds the location
  (`tg/tl_document_gen.go`).
- **Auth status:** `client.Auth().Status(ctx) (*auth.Status, error)`;
  `Status.Authorized bool` — `telegram/auth/status.go`. Skips the bot
  re-login when the stored session is still valid.
- **Session file mode:** `session.FileStorage.StoreSession` writes with mode
  0600 — `session/storage_file.go`. The directory is ours to create 0700.
- **Channel id conversion:** Bot-API `-100<id>` → MTProto `<id>` is
  `-1_000_000_000_000 - id` (`constant.ZeroTDLibChannelID`,
  `constant/tdlib_ids.go`). The PoC does the arithmetic itself.
- **Upload parts limit is ambiguous in gotd:** `constant.UploadMaxParts =
  3999` but its comment says `file_part` runs 0..3,999 (4,000 parts); gotd
  only checks it for small files (`telegram/uploader/part.go`, `initUpload`).
  At 512 KiB that is 1999.5 or 2000 MiB. Our `MaxSegmentSize` of 2000 MiB
  sits on that edge.

**UNVERIFIED** (the PoC exists to settle these)

- Whether the upload parts limit is 3,999 or 4,000, i.e. whether a 2000 MiB
  segment is accepted.
- Whether a document's `access_hash`/`file_reference` fetched by one bot
  works for another. The PoC avoids relying on it: every bot calls `Stat`
  (getMessages) itself.
- Whether `ForceFile` keeps a video file byte-identical. `poc up` warns if
  the size Telegram reports differs from the file size; `poc down` checks
  SHA-256.
- Whether several upload parts in flight per connection (our 4) trigger
  transport error -429. gotd's comment puts the risk at ≥4 MiB per
  connection; we send 4 × 512 KiB = 2 MiB.
- Whether pieces of one upload can come from different bots. The PoC does
  not try: one document is uploaded through one bot.
