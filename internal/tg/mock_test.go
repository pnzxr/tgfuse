package tg

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

const testPart = 1024

func payload(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + i/256)
	}
	return b
}

// upload stores n bytes through bot and returns the segment and its bytes.
func upload(t *testing.T, bot Transport, n int) (Segment, []byte) {
	t.Helper()
	data := payload(n)
	seg, err := bot.UploadSegment(context.Background(), "x", bytes.NewReader(data), int64(n), nil)
	if err != nil {
		t.Fatal(err)
	}
	return seg, data
}

func TestMockRoundTripAcrossBots(t *testing.T) {
	ch := NewMockChannel()
	a, b := ch.NewBot(testPart), ch.NewBot(testPart)
	size := 3*testPart + 100 // partial last part
	seg, data := upload(t, a, size)
	if seg.Size != int64(size) {
		t.Fatalf("size %d", seg.Size)
	}
	for _, tc := range []struct{ off, n int64 }{
		{0, testPart}, {testPart, 2 * testPart}, {3 * testPart, 100}, {0, int64(size)},
	} {
		var out bytes.Buffer
		if err := b.ReadRange(context.Background(), seg.MsgID, tc.off, tc.n, &out); err != nil {
			t.Fatalf("%v: %v", tc, err)
		}
		if !bytes.Equal(out.Bytes(), data[tc.off:tc.off+tc.n]) {
			t.Fatalf("%v: wrong bytes", tc)
		}
	}
}

func TestMockBadRange(t *testing.T) {
	bot := NewMockChannel().NewBot(testPart)
	seg, _ := upload(t, bot, 3*testPart)
	for _, tc := range []struct{ off, n int64 }{
		{1, testPart}, {0, 10}, {0, 4 * testPart}, {-testPart, testPart}, {0, 0}, {3 * testPart, testPart},
	} {
		err := bot.ReadRange(context.Background(), seg.MsgID, tc.off, tc.n, &bytes.Buffer{})
		if !errors.Is(err, ErrBadRange) {
			t.Errorf("%v: got %v, want ErrBadRange", tc, err)
		}
	}
}

func TestMockDelete(t *testing.T) {
	bot := NewMockChannel().NewBot(testPart)
	seg, _ := upload(t, bot, testPart)
	if err := bot.DeleteMessages(context.Background(), []int{seg.MsgID, 999}); err != nil {
		t.Fatal(err)
	}
	err := bot.ReadRange(context.Background(), seg.MsgID, 0, testPart, &bytes.Buffer{})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}
}

func TestMockDeadBot(t *testing.T) {
	ch := NewMockChannel()
	a, b := ch.NewBot(testPart), ch.NewBot(testPart)
	seg, _ := upload(t, a, testPart)
	a.SetDead(true)
	if err := a.ReadRange(context.Background(), seg.MsgID, 0, testPart, &bytes.Buffer{}); !errors.Is(err, ErrBotDead) {
		t.Fatalf("got %v, want ErrBotDead", err)
	}
	if err := b.ReadRange(context.Background(), seg.MsgID, 0, testPart, &bytes.Buffer{}); err != nil {
		t.Fatalf("other bot must still work: %v", err)
	}
	a.SetDead(false)
	if err := a.DeleteMessages(context.Background(), nil); err != nil {
		t.Fatalf("revived bot: %v", err)
	}
}

func TestMockFloodWait(t *testing.T) {
	bot := NewMockChannel().NewBot(testPart)
	seg, _ := upload(t, bot, testPart)
	bot.QueueFlood(2, 7*time.Second)
	for i := 0; i < 2; i++ {
		var fw *FloodWaitError
		err := bot.ReadRange(context.Background(), seg.MsgID, 0, testPart, &bytes.Buffer{})
		if !errors.As(err, &fw) || fw.Wait != 7*time.Second {
			t.Fatalf("call %d: got %v, want FloodWaitError{7s}", i, err)
		}
	}
	if err := bot.ReadRange(context.Background(), seg.MsgID, 0, testPart, &bytes.Buffer{}); err != nil {
		t.Fatalf("after the queue drained: %v", err)
	}
}

func TestMockFailRate(t *testing.T) {
	bot := NewMockChannel().NewBot(testPart)
	seg, _ := upload(t, bot, testPart)
	read := func() error { return bot.ReadRange(context.Background(), seg.MsgID, 0, testPart, &bytes.Buffer{}) }

	bot.SetFailRate(1)
	if err := read(); !errors.Is(err, ErrInjected) {
		t.Fatalf("rate 1: got %v", err)
	}
	bot.SetFailRate(0.5)
	fails := 0
	for i := 0; i < 200; i++ {
		if read() != nil {
			fails++
		}
	}
	if fails < 60 || fails > 140 {
		t.Fatalf("rate 0.5 gave %d/200 failures", fails)
	}
	bot.SetFailRate(0)
	if err := read(); err != nil {
		t.Fatalf("rate 0: %v", err)
	}
}

func TestMockLatencyAndCancel(t *testing.T) {
	bot := NewMockChannel().NewBot(testPart)
	bot.SetLatency(30 * time.Millisecond)
	start := time.Now()
	if err := bot.DeleteMessages(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < 30*time.Millisecond {
		t.Fatal("latency not applied")
	}
	bot.SetLatency(time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := bot.DeleteMessages(ctx, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want DeadlineExceeded", err)
	}
}

func TestMockClosed(t *testing.T) {
	bot := NewMockChannel().NewBot(testPart)
	_ = bot.Close()
	if err := bot.DeleteMessages(context.Background(), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestMockConcurrent(t *testing.T) {
	ch := NewMockChannel()
	bots := []*MockBot{ch.NewBot(testPart), ch.NewBot(testPart)}
	seg, data := upload(t, bots[0], 8*testPart)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var out bytes.Buffer
			off := int64(i%8) * testPart
			if err := bots[i%2].ReadRange(context.Background(), seg.MsgID, off, testPart, &out); err != nil ||
				!bytes.Equal(out.Bytes(), data[off:off+testPart]) {
				t.Errorf("reader %d: %v", i, err)
			}
		}()
	}
	wg.Wait()
}

func TestMockCutAndLostModes(t *testing.T) {
	ch := NewMockChannel()
	bot := ch.NewBot(testPart)
	seg, data := upload(t, bot, 3*testPart)

	bot.FailAfterBytes(testPart+10, 1)
	var out bytes.Buffer
	if err := bot.ReadRange(context.Background(), seg.MsgID, 0, 3*testPart, &out); !errors.Is(err, ErrInjected) || int64(out.Len()) != testPart+10 {
		t.Fatalf("cut read: %v after %d bytes", err, out.Len())
	}
	out.Reset()
	if err := bot.ReadRange(context.Background(), seg.MsgID, 0, 3*testPart, &out); err != nil || !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("read after the cut was used up: %v", err)
	}

	bot.FailAfterBytes(100, 1)
	r := bytes.NewReader(payload(2 * testPart))
	if _, err := bot.UploadSegment(context.Background(), "x", r, 2*testPart, nil); !errors.Is(err, ErrInjected) || r.Len() != 2*testPart-100 {
		t.Fatalf("cut upload: %v, %d bytes left unread", err, r.Len())
	}
	if ch.Messages() != 1 {
		t.Fatal("a cut upload stored a message")
	}

	bot.FailAfterSend(1)
	if _, err := bot.UploadSegment(context.Background(), "x", bytes.NewReader(payload(testPart)), testPart, nil); !errors.Is(err, ErrInjected) {
		t.Fatalf("lost answer: %v", err)
	}
	if ch.Messages() != 2 {
		t.Fatalf("%d messages: the segment must be stored although the answer was lost", ch.Messages())
	}
}
