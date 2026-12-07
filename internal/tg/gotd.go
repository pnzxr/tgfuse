package tg

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/downloader/fileref"
	"github.com/gotd/td/telegram/message/unpack"
	"github.com/gotd/td/telegram/uploader"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/pnzxr/tgfuse/internal/config"
)

// BotParams configures one gotd-backed bot. Sizes come from config.Speed.
type BotParams struct {
	Index     int // position in the config, for messages only
	Token     string
	APIID     int
	APIHash   string
	ChannelID int64 // Bot-API style, e.g. -1001234567890
	Conns     int   // connections for the upload and file-download pools
	Inflight  int   // upload parts in flight per connection
	PartSize  int   // bytes, 512 KiB
	// SessionDir holds one session file per bot. The files are secret.
	SessionDir string
	// OnFlood, if set, is called for every FLOOD_WAIT this bot sees, including
	// the ones gotd's uploader/downloader absorb by sleeping and retrying
	// (docs/gotd-notes.md §6). It must not block.
	OnFlood func(bot int, wait time.Duration)
}

// DefaultSessionDir is where bot session files live.
func DefaultSessionDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".local", "share", "tgfuse", "sessions"), nil
}

// plainChannelID converts a Bot-API channel id (-100<id>) to the MTProto id
// (docs/gotd-notes.md §2, constant.ZeroTDLibChannelID).
func plainChannelID(id int64) (int64, error) {
	const zero = -1_000_000_000_000
	if id >= zero {
		return 0, errors.New("channel_id must be a channel id like -100XXXXXXXXXX")
	}
	return zero - id, nil
}

// sessionName derives the session file name from the bot id (the part of the
// token before ':'), never from the secret.
func sessionName(token string) (string, error) {
	id, _, ok := strings.Cut(token, ":")
	if !ok || id == "" || strings.Trim(id, "0123456789") != "" {
		return "", errors.New("bot token must look like <id>:<secret>")
	}
	return "bot-" + id + ".session", nil
}

// docLoc is a document location as seen by this bot. Locations are per bot,
// so each bot resolves its own on first read (docs/gotd-notes.md §5).
type docLoc struct {
	loc  tg.InputFileLocationClass
	size int64
}

type gotdBot struct {
	p       BotParams
	client  *telegram.Client
	api     *tg.Client
	peer    *tg.InputPeerChannel
	channel *tg.InputChannel

	cancel    context.CancelFunc
	done      chan error
	closeOnce sync.Once
	closeErr  error

	mu   sync.Mutex
	locs map[int]docLoc
}

var _ Transport = (*gotdBot)(nil)

// OpenBot starts a bot client, logs in (reusing the stored session) and
// resolves the channel. The returned Transport must be closed.
func OpenBot(ctx context.Context, p BotParams) (Transport, error) {
	plain, err := plainChannelID(p.ChannelID)
	if err != nil {
		return nil, err
	}
	name, err := sessionName(p.Token)
	if err != nil {
		return nil, fmt.Errorf("bot %d: %w", p.Index, err)
	}
	if err := os.MkdirAll(p.SessionDir, 0o700); err != nil {
		return nil, fmt.Errorf("session dir: %w", err)
	}

	b := &gotdBot{p: p, locs: map[int]docLoc{}, done: make(chan error, 1)}
	b.client = telegram.NewClient(p.APIID, p.APIHash, telegram.Options{
		SessionStorage: &session.FileStorage{Path: filepath.Join(p.SessionDir, name)},
		NoUpdates:      true,
		UploadPoolSize: int64(p.Conns),
		FilePoolSize:   int64(p.Conns),
		Middlewares:    []telegram.Middleware{floodMiddleware(p.Index, p.OnFlood)},
	})

	runCtx, cancel := context.WithCancel(ctx)
	b.cancel = cancel
	ready := make(chan struct{})
	go func() {
		b.done <- b.client.Run(runCtx, func(ctx context.Context) error {
			if err := b.setup(ctx, plain); err != nil {
				return err
			}
			close(ready)
			<-ctx.Done()
			return nil
		})
	}()

	select {
	case <-ready:
		return b, nil
	case err := <-b.done:
		cancel()
		if err == nil {
			err = errors.New("client stopped before it was ready")
		}
		return nil, fmt.Errorf("bot %d: %w", p.Index, wrapErr(err))
	case <-ctx.Done():
		cancel()
		return nil, ctx.Err()
	}
}

func (b *gotdBot) setup(ctx context.Context, plainChannel int64) error {
	st, err := b.client.Auth().Status(ctx)
	if err != nil {
		return fmt.Errorf("auth status: %w", err)
	}
	if !st.Authorized {
		if _, err := b.client.Auth().Bot(ctx, b.p.Token); err != nil {
			return fmt.Errorf("bot login: %w", err)
		}
	}
	b.api = b.client.API()

	// docs/gotd-notes.md §2. UNVERIFIED: a zero access hash resolves the
	// channel for a bot that is a member/admin of it.
	res, err := b.api.ChannelsGetChannels(ctx, []tg.InputChannelClass{&tg.InputChannel{ChannelID: plainChannel}})
	if err != nil {
		return fmt.Errorf("resolve channel (is the bot an admin of it?): %w", err)
	}
	for _, c := range res.GetChats() {
		if ch, ok := c.(*tg.Channel); ok && ch.ID == plainChannel {
			b.peer = &tg.InputPeerChannel{ChannelID: ch.ID, AccessHash: ch.AccessHash}
			b.channel = &tg.InputChannel{ChannelID: ch.ID, AccessHash: ch.AccessHash}
			return nil
		}
	}
	return errors.New("resolve channel: not found in the response")
}

// floodMiddleware reports every FLOOD_WAIT a request hits (see BotParams.OnFlood)
// and turns long ones into FloodWaitError.
func floodMiddleware(bot int, onFlood func(int, time.Duration)) telegram.Middleware {
	return telegram.MiddlewareFunc(func(next tg.Invoker) telegram.InvokeFunc {
		return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
			err := next.Invoke(ctx, input, output)
			if d, ok := tgerr.AsFloodWait(err); ok {
				if onFlood != nil {
					onFlood(bot, d)
				}
				// gotd sleeps out every error AsFloodWait recognises, for as
				// long as the server says, holding the request and a pool
				// slot. Past a short wait hand it to the pool instead; our
				// error is not recognised, so gotd returns it as it is.
				if d > config.DefaultMaxAbsorbedFlood {
					return &FloodWaitError{Wait: d}
				}
			}
			return err
		}
	})
}

// wrapErr turns Telegram errors into the package's typed ones.
func wrapErr(err error) error {
	if err == nil {
		return nil
	}
	if d, ok := tgerr.AsFloodWait(err); ok {
		return &FloodWaitError{Wait: d}
	}
	// UNVERIFIED: exact error names for a revoked/banned bot; taken from the
	// Telegram error list, not yet seen live.
	if tgerr.Is(err, "ACCESS_TOKEN_INVALID", "ACCESS_TOKEN_EXPIRED", "AUTH_KEY_UNREGISTERED",
		"USER_DEACTIVATED", "USER_DEACTIVATED_BAN", "SESSION_REVOKED") {
		return fmt.Errorf("%w: %w", ErrBotDead, err)
	}
	return err
}

func (b *gotdBot) UploadSegment(ctx context.Context, name string, r io.Reader, size int64, caption func() string) (Segment, error) {
	// docs/gotd-notes.md §3: Client.Uploader() sends through UploadPoolSize
	// connections; WithThreads sets parts in flight (conns × inflight).
	// gotd retries FLOOD_WAIT on parts itself, so only the final send below can
	// surface a FloodWaitError.
	file, err := b.client.Uploader().
		WithPartSize(b.p.PartSize).
		WithThreads(threadsFrom(ctx, b.p.Conns*b.p.Inflight)).
		Upload(ctx, uploader.NewUpload(name, r, size))
	if err != nil {
		return Segment{}, fmt.Errorf("upload parts: %w", wrapErr(err))
	}

	rid, err := b.client.RandInt64()
	if err != nil {
		return Segment{}, err
	}
	var text string
	if caption != nil {
		text = caption()
	}
	// docs/gotd-notes.md §4. UNVERIFIED: ForceFile keeps it a plain document.
	upd, err := b.api.MessagesSendMedia(ctx, &tg.MessagesSendMediaRequest{
		Peer: b.peer,
		Media: &tg.InputMediaUploadedDocument{
			File:       file,
			MimeType:   "application/octet-stream",
			ForceFile:  true,
			Attributes: []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{FileName: name}},
		},
		Message:  text,
		RandomID: rid,
	})
	msg, err := unpack.Message(upd, err)
	if err != nil {
		return Segment{}, fmt.Errorf("send document: %w", wrapErr(err))
	}
	seg := Segment{MsgID: msg.ID}
	if doc, ok := messageDocument(msg); ok {
		seg.Size = doc.Size
	}
	return seg, nil
}

func messageDocument(msg *tg.Message) (*tg.Document, bool) {
	media, ok := msg.GetMedia()
	if !ok {
		return nil, false
	}
	md, ok := media.(*tg.MessageMediaDocument)
	if !ok {
		return nil, false
	}
	d, ok := md.GetDocument()
	if !ok {
		return nil, false
	}
	doc, ok := d.(*tg.Document)
	return doc, ok
}

// locate fetches the message as this bot and caches the document location.
func (b *gotdBot) locate(ctx context.Context, msgID int) (docLoc, error) {
	b.mu.Lock()
	dl, ok := b.locs[msgID]
	b.mu.Unlock()
	if ok {
		return dl, nil
	}
	res, err := b.api.ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{
		Channel: b.channel,
		ID:      []tg.InputMessageClass{&tg.InputMessageID{ID: msgID}},
	})
	if err != nil {
		return docLoc{}, fmt.Errorf("get message %d: %w", msgID, wrapErr(err))
	}
	mod, ok := res.AsModified()
	if !ok {
		return docLoc{}, fmt.Errorf("get message %d: unexpected result %T", msgID, res)
	}
	for _, m := range mod.GetMessages() {
		msg, ok := m.(*tg.Message)
		if !ok || msg.ID != msgID {
			continue
		}
		if doc, ok := messageDocument(msg); ok {
			dl = docLoc{loc: doc.AsInputDocumentFileLocation(""), size: doc.Size}
			b.mu.Lock()
			b.locs[msgID] = dl
			b.mu.Unlock()
			return dl, nil
		}
	}
	return docLoc{}, fmt.Errorf("message %d: %w", msgID, ErrNotFound)
}

// ReadRange uses the gotd downloader's Stream, which is sequential
// (downloader/builder.go:261), so parallelism comes from the caller running
// several ReadRange calls at once.
func (b *gotdBot) ReadRange(ctx context.Context, msgID int, off, n int64, w io.Writer) error {
	dl, err := b.locate(ctx, msgID)
	if err != nil {
		return err
	}
	if err := checkRange(off, n, dl.size, int64(b.p.PartSize)); err != nil {
		return err
	}
	// WithSize is the end of the range: the reader stops requesting parts at
	// that offset (downloader/reader.go:116). UNVERIFIED live: the byte
	// comparison in `tgfuse bots test` is what proves it.
	cw := &countWriter{w: w}
	_, err = b.client.Download(dl.loc).
		WithOffset(off).
		WithSize(off+n).
		WithRefresh(fileref.Message(b.api, b.peer, msgID, dl.loc)).
		Stream(ctx, cw)
	if err != nil {
		return wrapErr(err)
	}
	if cw.n != n {
		return fmt.Errorf("read range: got %d bytes, want %d: %w", cw.n, n, io.ErrUnexpectedEOF)
	}
	return nil
}

type countWriter struct {
	w io.Writer
	n int64
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// maxDeleteBatch is how many ids go in one channels.deleteMessages call.
// UNVERIFIED: 100 is the documented messages-per-call limit; not checked live.
const maxDeleteBatch = 100

func (b *gotdBot) DeleteMessages(ctx context.Context, msgIDs []int) error {
	for len(msgIDs) > 0 {
		n := min(len(msgIDs), maxDeleteBatch)
		if _, err := b.api.ChannelsDeleteMessages(ctx, &tg.ChannelsDeleteMessagesRequest{
			Channel: b.channel,
			ID:      msgIDs[:n],
		}); err != nil {
			return fmt.Errorf("delete messages: %w", wrapErr(err))
		}
		b.mu.Lock()
		for _, id := range msgIDs[:n] {
			delete(b.locs, id)
		}
		b.mu.Unlock()
		msgIDs = msgIDs[n:]
	}
	return nil
}

func (b *gotdBot) Close() error {
	b.closeOnce.Do(func() {
		b.cancel()
		if err := <-b.done; err != nil && !errors.Is(err, context.Canceled) {
			b.closeErr = err
		}
	})
	return b.closeErr
}
