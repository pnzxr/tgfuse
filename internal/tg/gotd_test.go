package tg

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tgerr"
)

func TestPlainChannelID(t *testing.T) {
	if got, err := plainChannelID(-1001234567890); err != nil || got != 1234567890 {
		t.Fatalf("got %d, %v", got, err)
	}
	for _, bad := range []int64{0, 123, -123, -1000000000000} {
		if _, err := plainChannelID(bad); err == nil {
			t.Errorf("%d accepted", bad)
		}
	}
}

func TestSessionName(t *testing.T) {
	got, err := sessionName("12345:SECRET")
	if err != nil || got != "bot-12345.session" {
		t.Fatalf("got %q, %v", got, err)
	}
	for _, bad := range []string{"", "nocolon", ":secret", "ab:secret"} {
		if _, err := sessionName(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestWrapErr(t *testing.T) {
	var fw *FloodWaitError
	if err := wrapErr(tgerr.New(420, "FLOOD_WAIT_9")); !errors.As(err, &fw) || fw.Wait != 9*time.Second {
		t.Fatalf("flood: %v", err)
	}
	if err := wrapErr(tgerr.New(401, "ACCESS_TOKEN_INVALID")); !errors.Is(err, ErrBotDead) {
		t.Fatalf("dead: %v", err)
	}
	other := tgerr.New(400, "CHANNEL_INVALID")
	if err := wrapErr(other); err != error(other) {
		t.Fatalf("other changed: %v", err)
	}
	if wrapErr(nil) != nil {
		t.Fatal("nil")
	}
}

func TestThreadsFrom(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct{ hint, want int }{{0, 16}, {-3, 16}, {1, 1}, {12, 12}, {99, 16}} {
		got := threadsFrom(ctx, 16)
		if c.hint != 0 {
			got = threadsFrom(WithThreads(ctx, c.hint), 16)
		}
		if got != c.want {
			t.Errorf("hint %d: got %d, want %d", c.hint, got, c.want)
		}
	}
}

type failInvoker struct{ err error }

func (f failInvoker) Invoke(context.Context, bin.Encoder, bin.Decoder) error { return f.err }

// gotd's downloader and uploader sleep for any error tgerr.AsFloodWait
// recognises, as long as the server says, holding the request (and a pool
// slot) the whole time. Waits beyond maxAbsorbedFlood must come back as our
// FloodWaitError instead, so the pool can park the bot and send the job to
// another one.
func TestLongFloodWaitIsHandedToThePoolNotSleptOut(t *testing.T) {
	var seen time.Duration
	call := floodMiddleware(3, func(bot int, d time.Duration) {
		if bot != 3 {
			t.Errorf("bot %d", bot)
		}
		seen = d
	}).Handle(failInvoker{tgerr.New(420, "FLOOD_WAIT_600")})
	err := call(context.Background(), nil, nil)
	if _, absorbed := tgerr.AsFloodWait(err); absorbed {
		t.Fatalf("gotd would sleep 600s on %v", err)
	}
	var fw *FloodWaitError
	if !errors.As(wrapErr(err), &fw) || fw.Wait != 600*time.Second {
		t.Fatalf("got %v, want a FloodWaitError of 600s", err)
	}
	if seen != 600*time.Second {
		t.Fatalf("OnFlood saw %v", seen)
	}
}

func TestShortFloodWaitIsStillAbsorbedByGotd(t *testing.T) {
	orig := tgerr.New(420, "FLOOD_WAIT_2")
	var seen time.Duration
	call := floodMiddleware(0, func(_ int, d time.Duration) { seen = d }).Handle(failInvoker{orig})
	err := call(context.Background(), nil, nil)
	if d, ok := tgerr.AsFloodWait(err); !ok || d != 2*time.Second {
		t.Fatalf("short wait changed: %v", err)
	}
	if seen != 2*time.Second {
		t.Fatalf("OnFlood saw %v", seen)
	}
}
