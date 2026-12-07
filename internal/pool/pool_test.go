package pool

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pnzxr/tgfuse/internal/tg"
)

// Every test runs in a synctest bubble: time is fake, and the pool's timers,
// the mock bots' latency and the tests' sleeps all share it.

const (
	part    = 1024
	segSize = 64 * part
)

var errNet = errors.New("connection reset")

// seed stores one segment of random bytes and returns its id and content.
func seed(t *testing.T, ch *tg.MockChannel) (int, []byte) {
	t.Helper()
	data := make([]byte, segSize)
	rng := rand.New(rand.NewPCG(5, 6))
	for i := range data {
		data[i] = byte(rng.UintN(256))
	}
	seg, err := ch.NewBot(part).UploadSegment(context.Background(), "s", bytes.NewReader(data), segSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	return seg.MsgID, data
}

// mockBots makes n bots on one channel, all with the given latency.
func mockBots(ch *tg.MockChannel, n int, lat time.Duration) ([]*tg.MockBot, []tg.Transport) {
	bs := make([]*tg.MockBot, n)
	ts := make([]tg.Transport, n)
	for i := range bs {
		bs[i] = ch.NewBot(part)
		bs[i].SetLatency(lat)
		ts[i] = bs[i]
	}
	return bs, ts
}

func newPool(t *testing.T, ts []tg.Transport, o Options) *Pool {
	t.Helper()
	p, err := New(ts, o)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// readJob reads one part and checks the bytes.
func readJob(c Class, id int, blk int, want []byte) Job {
	off := int64(blk%(segSize/part)) * part
	return Job{Class: c, Run: func(ctx context.Context, s Slot) error {
		var buf bytes.Buffer
		if err := s.T.ReadRange(ctx, id, off, part, &buf); err != nil {
			return err
		}
		if !bytes.Equal(buf.Bytes(), want[off:off+part]) {
			return Permanent(fmt.Errorf("wrong bytes at %d", off))
		}
		s.Done(part)
		return nil
	}}
}

// burst runs n read jobs at once and returns the first error.
func burst(p *Pool, n int, id int, want []byte) error {
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- p.Do(context.Background(), readJob(Background, id, i, want))
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func TestFourBotsFinishFasterThanOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := func(bots int) time.Duration {
			ch := tg.NewMockChannel()
			id, want := seed(t, ch)
			_, ts := mockBots(ch, bots, 100*time.Millisecond)
			p := newPool(t, ts, Options{MaxInflight: 2})
			defer p.Close()
			start := time.Now()
			if err := burst(p, 64, id, want); err != nil {
				t.Fatal(err)
			}
			return time.Since(start)
		}
		one, four := run(1), run(4)
		t.Logf("1 bot %v, 4 bots %v", one, four)
		if one != 3200*time.Millisecond || four != 800*time.Millisecond {
			t.Fatalf("1 bot %v (want 3.2s), 4 bots %v (want 0.8s)", one, four)
		}
	})
}

// hook lets a test script one bot's behaviour.
type hook struct {
	tg.Transport
	read   func(ctx context.Context, id int, off, n int64, w io.Writer) error
	upload func(ctx context.Context, name string, r io.Reader, size int64, c func() string) (tg.Segment, error)
}

func (h *hook) ReadRange(ctx context.Context, id int, off, n int64, w io.Writer) error {
	if h.read != nil {
		return h.read(ctx, id, off, n, w)
	}
	return h.Transport.ReadRange(ctx, id, off, n, w)
}

func (h *hook) UploadSegment(ctx context.Context, name string, r io.Reader, size int64, c func() string) (tg.Segment, error) {
	if h.upload != nil {
		return h.upload(ctx, name, r, size, c)
	}
	return h.Transport.UploadSegment(ctx, name, r, size, c)
}

func TestBotDyingMidJobStillCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		id, want := seed(t, ch)
		gate := make(chan struct{})
		dying := &hook{Transport: ch.NewBot(part)}
		dyingUp := &hook{Transport: ch.NewBot(part)}
		dying.read = func(ctx context.Context, _ int, _, _ int64, w io.Writer) error {
			w.Write([]byte("partial garbage")) // half a result, then the bot dies
			<-gate
			return fmt.Errorf("read: %w", tg.ErrBotDead)
		}
		dyingUp.upload = func(ctx context.Context, _ string, r io.Reader, size int64, _ func() string) (tg.Segment, error) {
			io.CopyN(io.Discard, r, size/2) // dies with half the stream consumed
			<-gate
			return tg.Segment{}, tg.ErrBotDead
		}
		p := newPool(t, []tg.Transport{dying, dyingUp, ch.NewBot(part)}, Options{MaxInflight: 1})
		defer p.Close()

		var rd, up error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); rd = p.Do(context.Background(), readJob(Playback, id, 3, want)) }()
		synctest.Wait()
		// Bot 0 holds the read, so the upload lands on bot 1, which also dies.
		var newSeg tg.Segment
		var attempts atomic.Int32
		go func() {
			defer wg.Done()
			up = p.Do(context.Background(), Job{Class: Upload, Wide: true, Run: func(ctx context.Context, s Slot) error {
				attempts.Add(1)
				seg, err := s.T.UploadSegment(ctx, "u", bytes.NewReader(want), segSize, nil) // fresh reader per attempt
				newSeg = seg
				return err
			}})
		}()
		synctest.Wait()
		close(gate)
		wg.Wait()

		if rd != nil || up != nil {
			t.Fatalf("read %v, upload %v", rd, up)
		}
		if n := attempts.Load(); n != 2 {
			t.Fatalf("upload ran %d times, want 2 (dead bot, then the other)", n)
		}
		if ch.Messages() != 2 { // the seed plus exactly one upload: nothing half-stored
			t.Fatalf("%d messages", ch.Messages())
		}
		var back bytes.Buffer
		if err := ch.NewBot(part).ReadRange(context.Background(), newSeg.MsgID, 0, segSize, &back); err != nil || !bytes.Equal(back.Bytes(), want) {
			t.Fatalf("uploaded segment differs: %v", err)
		}
		st := p.Stats()
		if st[0].State != Dead || st[1].State != Dead || st[2].State != Healthy {
			t.Fatalf("stats %+v", st)
		}
		// Later work never goes to the dead bot.
		if err := burst(p, 20, id, want); err != nil {
			t.Fatal(err)
		}
	})
}

func TestAllBotsThrottled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		id, want := seed(t, ch)
		bs, ts := mockBots(ch, 3, 0)
		for _, b := range bs {
			b.QueueFlood(1, 10*time.Second) // the first request of every bot hits the flood
		}
		p := newPool(t, ts, Options{MaxInflight: 2})
		defer p.Close()

		start := time.Now()
		var done atomic.Int32
		var wg sync.WaitGroup
		for i := range 6 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := p.Do(context.Background(), readJob(Background, id, i, want)); err != nil {
					t.Error(err)
				}
				done.Add(1)
			}()
			synctest.Wait() // one at a time: jobs 1-3 meet one flood each, 4-6 queue behind parked bots
		}
		time.Sleep(5 * time.Second)
		if n := done.Load(); n != 0 {
			t.Fatalf("%d jobs finished while every bot was throttled", n)
		}
		for _, s := range p.Stats() {
			if s.State != Throttled || s.Wait != 5*time.Second || s.Limit != 1 {
				t.Fatalf("mid-wait %+v", s)
			}
		}
		wg.Wait()
		if d := time.Since(start); d != 10*time.Second {
			t.Fatalf("finished after %v, want exactly the 10s flood wait", d)
		}
	})
}

func TestPriorityOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		_, ts := mockBots(ch, 1, 0)
		p := newPool(t, ts, Options{MaxInflight: 1})
		defer p.Close()

		release := make(chan struct{})
		var mu sync.Mutex
		var order []string
		var wg sync.WaitGroup
		submit := func(name string, c Class, block bool) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				p.Do(context.Background(), Job{Class: c, Run: func(context.Context, Slot) error {
					if block {
						<-release
					}
					mu.Lock()
					order = append(order, name)
					mu.Unlock()
					return nil
				}})
			}()
			synctest.Wait() // queued (or running) before the next one arrives
		}
		submit("blocker", Playback, true)
		submit("bg1", Background, false)
		submit("bg2", Background, false)
		submit("up", Upload, false)
		submit("play", Playback, false)
		close(release)
		wg.Wait()
		want := []string{"blocker", "play", "up", "bg1", "bg2"}
		if fmt.Sprint(order) != fmt.Sprint(want) {
			t.Fatalf("order %v, want %v", order, want)
		}
	})
}

func TestUploadLeavesRoomForPlayback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		_, ts := mockBots(ch, 1, 0)
		p := newPool(t, ts, Options{MaxInflight: 16})
		defer p.Close()

		if weight(true, 16) != 12 || weight(true, 4) != 3 || weight(true, 1) != 1 || weight(false, 16) != 1 {
			t.Fatal("weights")
		}
		release := make(chan struct{})
		var running atomic.Int32
		var wg sync.WaitGroup
		start := func(c Class, wide bool) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				p.Do(context.Background(), Job{Class: c, Wide: wide, Run: func(context.Context, Slot) error {
					running.Add(1)
					<-release
					return nil
				}})
			}()
		}
		start(Upload, true)
		start(Upload, true) // cannot fit next to the first one
		for range 5 {
			start(Playback, false)
		}
		synctest.Wait()
		// 12 slots for the upload + 4 playback reads; the 5th read and the second upload wait.
		if n := running.Load(); n != 5 {
			t.Fatalf("%d running, want 1 upload + 4 reads", n)
		}
		close(release)
		wg.Wait()
		if n := running.Load(); n != 7 {
			t.Fatalf("%d ran in total", n)
		}
	})
}

// storm runs closed-loop load (workers jobs at a time) until the returned stop is called.
func storm(p *Pool, workers int, id int, want []byte) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; ctx.Err() == nil; i += workers {
				if err := p.Do(ctx, readJob(Background, id, i, want)); err != nil && ctx.Err() == nil {
					panic(err)
				}
			}
		}()
	}
	return func() { cancel(); wg.Wait() }
}

func limitOf(p *Pool, bot int) int { return p.Stats()[bot].Limit }

func TestFloodStormHalvesOnceThenRecoversToMax(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		id, want := seed(t, ch)
		bs, ts := mockBots(ch, 1, 100*time.Millisecond)
		bs[0].QueueFlood(16, 3*time.Second) // all 16 requests in flight hit the same flood
		p := newPool(t, ts, Options{MaxInflight: 16, RecoverEvery: 5 * time.Second})
		defer p.Close()
		stop := storm(p, 64, id, want)

		time.Sleep(time.Second)
		if l := limitOf(p, 0); l != 8 { // halved once, not 16 times
			t.Fatalf("limit after one burst = %d, want 8", l)
		}
		// Parked until 3.1s, healthy interval ends 5s later: +1 per interval.
		for i, wantLimit := range []int{8, 9, 10, 11} {
			time.Sleep(time.Until(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC).Add(3100*time.Millisecond + time.Duration(i)*5*time.Second + 4900*time.Millisecond)))
			if l := limitOf(p, 0); l != wantLimit {
				t.Fatalf("at +%d intervals limit = %d, want %d", i, l, wantLimit)
			}
		}
		time.Sleep(60 * time.Second) // latency-bound work scales with the limit: back to the maximum
		if l := limitOf(p, 0); l != 16 {
			t.Fatalf("limit after recovery = %d, want 16", l)
		}
		stop()
	})
}

func TestNoteFloodBurstHalvesOnceWithoutParking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		_, ts := mockBots(ch, 2, 0)
		p := newPool(t, ts, Options{MaxInflight: 16})
		defer p.Close()
		for range 16 { // sixteen requests absorb the same flood
			p.NoteFlood(0, 2*time.Second)
		}
		if s := p.Stats()[0]; s.Limit != 8 || s.State != Healthy {
			t.Fatalf("%+v", s)
		}
		time.Sleep(2 * time.Second)
		p.NoteFlood(0, 2*time.Second) // a new flood after the wait: halve again
		p.NoteFlood(0, 2*time.Second)
		if l := limitOf(p, 0); l != 4 {
			t.Fatalf("limit %d, want 4", l)
		}
		for range 10 {
			time.Sleep(2 * time.Second)
			p.NoteFlood(0, 2*time.Second)
		}
		if l := limitOf(p, 0); l != 1 { // never below one
			t.Fatalf("limit %d, want 1", l)
		}
		p.NoteFlood(7, time.Second) // unknown bot: ignored
	})
}

// capped is a bot behind a link of fixed bandwidth: transfers queue up on it,
// so more requests in flight do not mean more bytes per second.
type capped struct {
	tg.Transport
	bw   float64
	mu   sync.Mutex
	busy time.Time
}

func (c *capped) ReadRange(ctx context.Context, id int, off, n int64, w io.Writer) error {
	c.mu.Lock()
	start := later(c.busy, time.Now())
	c.busy = start.Add(time.Duration(float64(n) / c.bw * float64(time.Second)))
	end := c.busy
	c.mu.Unlock()
	select {
	case <-time.After(time.Until(end)):
	case <-ctx.Done():
		return ctx.Err()
	}
	return c.Transport.ReadRange(ctx, id, off, n, w)
}

func TestGrowthStopsWhenThroughputStopsImproving(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		id, want := seed(t, ch)
		bot := &capped{Transport: ch.NewBot(part), bw: 200 * part} // 200 parts/s whatever the concurrency
		p := newPool(t, []tg.Transport{bot}, Options{MaxInflight: 16, RecoverEvery: 5 * time.Second})
		defer p.Close()
		stop := storm(p, 64, id, want)

		time.Sleep(time.Second)
		p.NoteFlood(0, time.Second) // 16 -> 8
		if l := limitOf(p, 0); l != 8 {
			t.Fatalf("limit %d, want 8", l)
		}
		time.Sleep(7 * time.Second) // first step (no baseline yet): 9
		if l := limitOf(p, 0); l != 9 {
			t.Fatalf("limit %d, want 9", l)
		}
		time.Sleep(10 * time.Second) // the +1 gained nothing: plateau, no further steps
		if l := limitOf(p, 0); l != 9 {
			t.Fatalf("limit %d, want it to stay at 9", l)
		}
		time.Sleep(time.Minute) // it may probe again after the plateau, but never runs away
		if l := limitOf(p, 0); l >= 14 {
			t.Fatalf("limit %d: growth did not stop", l)
		}
		stop()
	})
}

func TestFloodStormAcrossBotsKeepsDataCorrect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		id, want := seed(t, ch)
		bs, ts := mockBots(ch, 4, 20*time.Millisecond)
		for i, b := range bs {
			b.QueueFlood(30+10*i, time.Duration(1+i)*time.Second)
		}
		p := newPool(t, ts, Options{MaxInflight: 8, RecoverEvery: time.Second})
		defer p.Close()
		if err := burst(p, 300, id, want); err != nil {
			t.Fatal(err)
		}
		for _, s := range p.Stats() {
			if s.Limit < 1 || s.Limit > s.Max || s.State == Dead {
				t.Fatalf("%+v", s)
			}
		}
	})
}

func TestLatencySpikeShiftsWorkToHealthyBots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		id, want := seed(t, ch)
		bs, ts := mockBots(ch, 4, 100*time.Millisecond)
		p := newPool(t, ts, Options{MaxInflight: 4})
		defer p.Close()

		var perBot [4]atomic.Int64
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		for w := range 64 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := w; ctx.Err() == nil; i += 64 {
					j := readJob(Background, id, i, want)
					run := j.Run
					j.Run = func(ctx context.Context, s Slot) error {
						err := run(ctx, s)
						if err == nil {
							perBot[s.Bot].Add(1)
						}
						return err
					}
					p.Do(ctx, j)
				}
			}()
		}
		time.Sleep(time.Second)
		bs[2].SetLatency(30 * time.Second) // spike
		before := perBot[2].Load()
		time.Sleep(12 * time.Second) // a few time constants of the speed average
		st := p.Stats()
		cancel()
		wg.Wait()

		if got := perBot[2].Load() - before; got > 4 { // only what was already in flight
			t.Fatalf("spiking bot completed %d jobs after the spike", got)
		}
		for _, b := range []int{0, 1, 3} {
			if perBot[b].Load() < 150 {
				t.Fatalf("bot %d did only %d jobs", b, perBot[b].Load())
			}
			if st[b].Speed < 10*st[2].Speed {
				t.Fatalf("speeds: healthy bot %d %.0f B/s, spiking %.0f B/s", b, st[b].Speed, st[2].Speed)
			}
		}
	})
}

func TestNetworkErrorsBackOffAndRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		p := newPool(t, []tg.Transport{ch.NewBot(part)}, Options{BackoffBase: 500 * time.Millisecond})
		defer p.Close()
		var calls int
		start := time.Now()
		err := p.Do(context.Background(), Job{Class: Background, Run: func(context.Context, Slot) error {
			calls++
			if calls <= 3 {
				return errNet
			}
			return nil
		}})
		d := time.Since(start)
		// Waits of 0.5s, 1s, 2s, each scaled by a jitter in [0.5, 1].
		if err != nil || calls != 4 || d < 1750*time.Millisecond || d > 3500*time.Millisecond {
			t.Fatalf("err %v, %d calls, %v", err, calls, d)
		}

		calls = 0
		err = p.Do(context.Background(), Job{Class: Background, Run: func(context.Context, Slot) error { calls++; return errNet }})
		if !errors.Is(err, errNet) || calls != 5 { // DefaultMaxAttempts
			t.Fatalf("err %v after %d calls", err, calls)
		}
		// A success resets the backoff: the next failure waits at most 0.5s again.
		p.Do(context.Background(), Job{Class: Background, Run: func(context.Context, Slot) error { return nil }})
		calls = 0
		start = time.Now()
		p.Do(context.Background(), Job{Class: Background, Run: func(context.Context, Slot) error {
			calls++
			if calls == 1 {
				return errNet
			}
			return nil
		}})
		if d := time.Since(start); d > 500*time.Millisecond {
			t.Fatalf("backoff did not reset: %v", d)
		}
	})
}

func TestBackoffIsCapped(t *testing.T) {
	p := &Pool{opt: Options{BackoffBase: time.Second, BackoffMax: 10 * time.Second}}
	for _, n := range []int{1, 5, 40, 1000} {
		d := p.backoff(n)
		if d <= 0 || d > 10*time.Second {
			t.Fatalf("backoff(%d) = %v", n, d)
		}
	}
}

func TestPermanentErrorsAreNotRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		p := newPool(t, []tg.Transport{ch.NewBot(part)}, Options{})
		defer p.Close()
		for _, e := range []error{Permanent(errNet), fmt.Errorf("x: %w", tg.ErrNotFound), tg.ErrBadRange} {
			calls := 0
			err := p.Do(context.Background(), Job{Class: Playback, Run: func(context.Context, Slot) error { calls++; return e }})
			if !errors.Is(err, e) || calls != 1 {
				t.Fatalf("%v: got %v after %d calls", e, err, calls)
			}
		}
	})
}

func TestCancelWhileQueuedAndWhileRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		p := newPool(t, []tg.Transport{ch.NewBot(part)}, Options{MaxInflight: 1})
		defer p.Close()

		ctx, cancel := context.WithCancel(context.Background())
		var ran atomic.Bool
		runErr := make(chan error, 1)
		go func() {
			runErr <- p.Do(ctx, Job{Class: Background, Run: func(ctx context.Context, _ Slot) error {
				<-ctx.Done()
				return ctx.Err()
			}})
		}()
		synctest.Wait()
		queuedErr := make(chan error, 1)
		go func() {
			queuedErr <- p.Do(ctx, Job{Class: Background, Run: func(context.Context, Slot) error { ran.Store(true); return nil }})
		}()
		synctest.Wait()
		cancel()
		if err := <-runErr; !errors.Is(err, context.Canceled) {
			t.Fatalf("running: %v", err)
		}
		if err := <-queuedErr; !errors.Is(err, context.Canceled) || ran.Load() {
			t.Fatalf("queued: %v (ran %v)", err, ran.Load())
		}
		// The bot is free again.
		if err := p.Do(context.Background(), Job{Class: Background, Run: func(context.Context, Slot) error { return nil }}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestAllBotsDead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		if _, err := New(nil, Options{}); !errors.Is(err, ErrNoBots) {
			t.Fatalf("empty: %v", err)
		}
		if _, err := New([]tg.Transport{nil, nil}, Options{}); !errors.Is(err, ErrNoBots) {
			t.Fatalf("all nil: %v", err)
		}
		b0, b1 := ch.NewBot(part), ch.NewBot(part)
		b0.SetLatency(time.Second)
		b1.SetLatency(time.Second)
		p := newPool(t, []tg.Transport{nil, b0, b1}, Options{MaxInflight: 1}) // bot 0 never logged in
		defer p.Close()
		if st := p.Stats(); st[0].State != Dead || st[0].Bot != 0 || p.Alive() != 2 {
			t.Fatalf("%+v", st)
		}
		id, want := seed(t, ch)
		errs := make(chan error, 5)
		for i := range 5 {
			go func() { errs <- p.Do(context.Background(), readJob(Background, id, i, want)) }()
		}
		time.Sleep(500 * time.Millisecond)
		b0.SetDead(true)
		b1.SetDead(true)
		var ok, noBots int
		for range 5 {
			switch err := <-errs; {
			case err == nil:
				ok++ // already past the dead check inside the mock when it died
			case errors.Is(err, ErrNoBots):
				noBots++
			default:
				t.Fatalf("got %v", err)
			}
		}
		if ok != 2 || noBots != 3 {
			t.Fatalf("%d finished, %d got ErrNoBots", ok, noBots)
		}
		if err := p.Do(context.Background(), readJob(Background, id, 0, want)); !errors.Is(err, ErrNoBots) {
			t.Fatalf("new job: %v", err)
		}
	})
}

func TestQueueIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		p := newPool(t, []tg.Transport{ch.NewBot(part)}, Options{MaxInflight: 1, MaxJobs: 2})
		defer p.Close()
		release := make(chan struct{})
		var started atomic.Int32
		var wg sync.WaitGroup
		for range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				p.Do(context.Background(), Job{Class: Background, Run: func(context.Context, Slot) error {
					started.Add(1)
					<-release
					return nil
				}})
			}()
			synctest.Wait()
		}
		// One running, one queued, the third caller is still waiting for room.
		p.mu.Lock()
		queued := len(p.q[Background])
		p.mu.Unlock()
		if started.Load() != 1 || queued != 1 || len(p.sem[Background]) != 2 {
			t.Fatalf("started %d, queued %d, outstanding %d", started.Load(), queued, len(p.sem))
		}
		close(release)
		wg.Wait()
	})
}

func TestClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		p := newPool(t, []tg.Transport{ch.NewBot(part)}, Options{MaxInflight: 1})
		running := make(chan error, 1)
		queued := make(chan error, 1)
		go func() {
			running <- p.Do(context.Background(), Job{Class: Background, Run: func(ctx context.Context, _ Slot) error {
				<-ctx.Done()
				return ctx.Err()
			}})
		}()
		synctest.Wait()
		go func() {
			queued <- p.Do(context.Background(), Job{Class: Background, Run: func(context.Context, Slot) error { return nil }})
		}()
		synctest.Wait()
		p.Close()
		p.Close() // idempotent
		if err := <-running; !errors.Is(err, ErrClosed) {
			t.Fatalf("running: %v", err)
		}
		if err := <-queued; !errors.Is(err, ErrClosed) {
			t.Fatalf("queued: %v", err)
		}
		if err := p.Do(context.Background(), Job{Run: func(context.Context, Slot) error { return nil }}); !errors.Is(err, ErrClosed) {
			t.Fatalf("after close: %v", err)
		}
	})
}

func TestSlotDoneFeedsSpeed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		p := newPool(t, []tg.Transport{ch.NewBot(part), ch.NewBot(part)}, Options{MaxInflight: 1})
		defer p.Close()
		// Bot 0 moves 1 MB/s, bot 1 stays idle.
		var wg sync.WaitGroup
		ctx, cancel := context.WithCancel(context.Background())
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				p.Do(ctx, Job{Class: Background, Run: func(ctx context.Context, s Slot) error {
					time.Sleep(100 * time.Millisecond)
					s.Done(100_000)
					return nil
				}})
			}
		}()
		time.Sleep(30 * time.Second)
		st := p.Stats()
		cancel()
		wg.Wait()
		if s := st[0].Speed; s < 0.95e6 || s > 1.05e6 || st[1].Speed != 0 {
			t.Fatalf("speeds %.0f and %.0f B/s", st[0].Speed, st[1].Speed)
		}
	})
}

func TestCloseWhileAJobIsBeingRequeued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		p := newPool(t, []tg.Transport{ch.NewBot(part)}, Options{MaxInflight: 1})
		gate := make(chan struct{})
		res := make(chan error, 1)
		go func() {
			res <- p.Do(context.Background(), Job{Class: Background, Run: func(context.Context, Slot) error {
				<-gate
				return &tg.FloodWaitError{Wait: time.Hour} // wants a retry, but the pool is closing
			}})
		}()
		synctest.Wait()
		// Close has drained the queue but not yet cancelled the attempt when it finishes.
		p.mu.Lock()
		p.closed = true
		p.mu.Unlock()
		close(gate)
		synctest.Wait()
		if err := <-res; !errors.Is(err, ErrClosed) {
			t.Fatalf("got %v", err)
		}
		p.Close()
	})
}

func TestAvoidSendsJobToAnotherBot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := tg.NewMockChannel()
		_, ts := mockBots(ch, 3, 0)
		p := newPool(t, ts, Options{MaxInflight: 2})
		defer p.Close()
		var used [3]atomic.Int32
		for range 30 {
			p.Do(context.Background(), Job{Class: Playback, Avoid: []int{0, 1}, Run: func(_ context.Context, s Slot) error {
				used[s.Bot].Add(1)
				return nil
			}})
		}
		if used[0].Load() != 0 || used[1].Load() != 0 || used[2].Load() != 30 {
			t.Fatalf("%d %d %d", used[0].Load(), used[1].Load(), used[2].Load())
		}
		// A busy preferred bot makes the job wait rather than run on an avoided one.
		release := make(chan struct{})
		var wg sync.WaitGroup
		for range 2 { // fill bot 2 (limit 2)
			wg.Add(1)
			go func() {
				defer wg.Done()
				p.Do(context.Background(), Job{Class: Playback, Avoid: []int{0, 1}, Run: func(context.Context, Slot) error { <-release; return nil }})
			}()
		}
		synctest.Wait()
		var ran atomic.Bool
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.Do(context.Background(), Job{Class: Playback, Avoid: []int{0, 1}, Run: func(_ context.Context, s Slot) error {
				ran.Store(true)
				if s.Bot != 2 {
					t.Errorf("ran on bot %d", s.Bot)
				}
				return nil
			}})
		}()
		synctest.Wait()
		if ran.Load() {
			t.Fatal("ran while its only allowed bot was full")
		}
		close(release)
		wg.Wait()

		// If every live bot is avoided, the job still runs somewhere.
		p2 := newPool(t, ts[:2], Options{})
		defer p2.Close()
		if err := p2.Do(context.Background(), Job{Class: Playback, Avoid: []int{0, 1}, Run: func(context.Context, Slot) error { return nil }}); err != nil {
			t.Fatal(err)
		}
	})
}
