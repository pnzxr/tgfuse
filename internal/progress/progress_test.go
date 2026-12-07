package progress

import (
	"bytes"
	"context"
	"math"
	"strings"
	"sync"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newT() (*Tracker, *clock) {
	c := &clock{time.Unix(1000, 0)}
	return NewTracker(c.now), c
}

func near(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.IsNaN(got) || math.IsInf(got, 0) || math.Abs(got-want) > 0.01*math.Max(1, math.Abs(want)) {
		t.Fatalf("%s = %v, want %v", name, got, want)
	}
}

func TestZeroBytesAndZeroElapsed(t *testing.T) {
	tr, c := newT()
	s := tr.Snapshot() // no time has passed at all
	if s.Speed != 0 || s.AvgSpeed != 0 || s.Percent != 0 || s.ETAKnown {
		t.Fatalf("%+v", s)
	}
	tr.SetBytes(0, 1000)
	c.advance(2 * time.Second)
	if s = tr.Snapshot(); s.Speed != 0 || s.AvgSpeed != 0 || s.ETAKnown {
		t.Fatalf("no bytes: %+v", s)
	}
	_ = Line(s)
}

func TestEmptyTransferIsDone(t *testing.T) {
	tr, c := newT()
	tr.SetBytes(0, 0)
	c.advance(time.Second)
	if s := tr.Snapshot(); s.ETAKnown && s.ETA != 0 || s.Percent != 0 {
		t.Fatalf("%+v", s)
	}
}

func TestSteadyRateAndETA(t *testing.T) {
	tr, c := newT()
	for i := 1; i <= 4; i++ {
		c.advance(time.Second)
		tr.SetBytes(int64(i)*1_000_000, 10_000_000)
	}
	s := tr.Snapshot()
	near(t, "speed", s.Speed, 1e6)
	near(t, "avg", s.AvgSpeed, 1e6)
	near(t, "percent", s.Percent, 40)
	if !s.ETAKnown || s.ETA != 6*time.Second {
		t.Fatalf("eta %v %v", s.ETA, s.ETAKnown)
	}
}

func TestSubSecondTransfer(t *testing.T) {
	tr, c := newT()
	c.advance(50 * time.Millisecond)
	tr.SetBytes(1000, 1000)
	s := tr.Snapshot()
	near(t, "speed", s.Speed, 20000)
	near(t, "avg", s.AvgSpeed, 20000)
	if !s.ETAKnown || s.ETA != 0 || s.Percent != 100 {
		t.Fatalf("%+v", s)
	}
	if got := Summary("uploaded", s); !strings.Contains(got, "uploaded 1000 B in 50ms") {
		t.Fatal(got)
	}
}

func TestMovingAverageForgetsOldSpeed(t *testing.T) {
	tr, c := newT()
	c.advance(time.Second)
	tr.SetBytes(100_000_000, 1_000_000_000) // fast burst
	for i := 0; i < 10; i++ {               // then 1 MB/s for 10 s
		c.advance(time.Second)
		tr.SetBytes(100_000_000+int64(i+1)*1_000_000, 1_000_000_000)
	}
	s := tr.Snapshot()
	near(t, "speed", s.Speed, 1e6)
	if s.AvgSpeed < 9e6 {
		t.Fatalf("avg %v should still remember the burst", s.AvgSpeed)
	}
}

func TestStalledTransfer(t *testing.T) {
	tr, c := newT()
	c.advance(time.Second)
	tr.SetBytes(1_000_000, 10_000_000)
	c.advance(30 * time.Second) // nothing since
	s := tr.Snapshot()
	if s.Speed != 0 || s.ETAKnown {
		t.Fatalf("stalled: %+v", s)
	}
	near(t, "avg", s.AvgSpeed, 1_000_000.0/31)
	if !strings.Contains(Line(s), "ETA unknown") {
		t.Fatal(Line(s))
	}
}

func TestProgressGoingBackwardsNeverNegative(t *testing.T) {
	tr, c := newT()
	c.advance(time.Second)
	tr.SetBytes(5000, 10000)
	c.advance(time.Second)
	tr.SetBytes(1000, 10000) // a segment is being redone
	if s := tr.Snapshot(); s.Speed < 0 || s.AvgSpeed < 0 {
		t.Fatalf("%+v", s)
	}
}

func TestFormatting(t *testing.T) {
	for n, want := range map[int64]string{0: "0 B", 1023: "1023 B", 1024: "1.0 KiB", 3 << 20: "3.0 MiB", 5 << 30: "5.0 GiB", 2 << 40: "2.0 TiB", 3000 << 40: "3000.0 TiB"} {
		if got := Bytes(n); got != want {
			t.Errorf("Bytes(%d) = %q, want %q", n, got, want)
		}
	}
	for d, want := range map[time.Duration]string{0: "0:00", 75 * time.Second: "1:15", 3*time.Hour + 5*time.Minute: "3h05m"} {
		if got := eta(Snapshot{ETA: d, ETAKnown: true}); got != want {
			t.Errorf("eta(%v) = %q, want %q", d, got, want)
		}
	}
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func TestReporterModes(t *testing.T) {
	for _, tty := range []bool{true, false} {
		tr := NewTracker(nil)
		tr.SetBytes(10, 100)
		var out syncBuf
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		r := &Reporter{T: tr, W: &out, TTY: tty, LogEvery: 10 * time.Millisecond}
		go func() { r.Run(ctx); close(done) }()
		time.Sleep(700 * time.Millisecond)
		cancel()
		<-done
		got := out.String()
		if !strings.Contains(got, "10.0%") {
			t.Fatalf("tty=%v: %q", tty, got)
		}
		if tty != strings.Contains(got, "\r") || tty != strings.HasSuffix(got, "\r\x1b[K") {
			t.Fatalf("tty=%v: wrong control chars %q", tty, got)
		}
		if !tty && strings.Count(got, "\n") < 2 {
			t.Fatalf("log lines: %q", got)
		}
	}
}
