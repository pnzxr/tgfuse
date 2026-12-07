// Package progress tracks a transfer's speed and ETA and prints it as one
// live line (terminal) or a periodic log line (anything else).
package progress

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"
)

// Window is how far back the current speed looks.
const Window = 5 * time.Second

type sample struct {
	t    time.Time
	done int64
}

// Tracker is safe for concurrent use. The clock is injectable for tests.
type Tracker struct {
	mu       sync.Mutex
	now      func() time.Time
	start    time.Time
	total    int64
	done     int64
	segDone  int
	segTotal int
	samples  []sample
}

// NewTracker starts the clock now. A nil now means time.Now.
func NewTracker(now func() time.Time) *Tracker {
	if now == nil {
		now = time.Now
	}
	t := &Tracker{now: now, start: now()}
	t.samples = []sample{{t.start, 0}}
	return t
}

// SetBytes records absolute progress. done may go down when work is redone.
func (t *Tracker) SetBytes(done, total int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.done, t.total = done, total
	t.samples = append(t.samples, sample{t.now(), done})
}

// SetSegments records how many segments are finished.
func (t *Tracker) SetSegments(done, total int) {
	t.mu.Lock()
	t.segDone, t.segTotal = done, total
	t.mu.Unlock()
}

// Snapshot is one reading. Speeds are bytes/s; ETA is only meaningful when ETAKnown.
type Snapshot struct {
	Done, Total       int64
	SegDone, SegTotal int
	Percent           float64
	Speed, AvgSpeed   float64
	ETA               time.Duration
	ETAKnown          bool
	Elapsed           time.Duration
}

func (t *Tracker) Snapshot() Snapshot {
	t.mu.Lock()
	s := t.snapshot()
	t.mu.Unlock()
	return s
}

func (t *Tracker) snapshot() Snapshot {
	now := t.now()
	s := Snapshot{Done: t.done, Total: t.total, SegDone: t.segDone, SegTotal: t.segTotal, Elapsed: now.Sub(t.start)}
	if t.total > 0 {
		s.Percent = min(100, float64(t.done)*100/float64(t.total))
	}
	if s.Elapsed > 0 {
		s.AvgSpeed = max(0, float64(t.done)/s.Elapsed.Seconds())
	}

	// Keep the newest sample older than the window as the baseline, drop the rest.
	cut := now.Add(-Window)
	i := 0
	for i+1 < len(t.samples) && t.samples[i+1].t.Before(cut) {
		i++
	}
	t.samples = t.samples[i:]
	base := t.samples[0]
	if dt := now.Sub(base.t); dt > 0 { // a stall keeps the old baseline, so this decays to 0
		s.Speed = max(0, float64(t.done-base.done)/dt.Seconds())
	}

	switch remaining := t.total - t.done; {
	case t.total > 0 && remaining <= 0:
		s.ETAKnown = true
	case t.total > 0 && s.Speed > 0:
		s.ETA, s.ETAKnown = time.Duration(float64(remaining)/s.Speed*float64(time.Second)), true
	}
	return s
}

// Bytes formats a size in KiB/MiB/GiB/TiB.
func Bytes(n int64) string {
	f := float64(n)
	if f < 1024 {
		return fmt.Sprintf("%d B", n)
	}
	for _, u := range "KMGT" {
		f /= 1024
		if f < 1024 || u == 'T' {
			return fmt.Sprintf("%.1f %ciB", f, u)
		}
	}
	return ""
}

func rate(bps float64) string { return fmt.Sprintf("%.1f MB/s", bps/1e6) }

func eta(s Snapshot) string {
	if !s.ETAKnown {
		return "unknown"
	}
	d := s.ETA.Round(time.Second)
	if d >= time.Hour {
		return fmt.Sprintf("%dh%02dm", int(d.Hours()), int(d.Minutes())%60)
	}
	return fmt.Sprintf("%d:%02d", int(d.Minutes()), int(d.Seconds())%60)
}

// Line is the one-line progress text.
func Line(s Snapshot) string {
	l := fmt.Sprintf("%5.1f%%  %s / %s  now %s  ETA %s  seg %d/%d",
		s.Percent, Bytes(s.Done), Bytes(s.Total), rate(s.Speed), eta(s), s.SegDone, s.SegTotal)
	return l
}

// Summary is the final line, e.g. "uploaded 1.0 GiB in 12s (avg 89.4 MB/s), 2/2 segments".
func Summary(verb string, s Snapshot) string {
	return fmt.Sprintf("%s %s in %s (avg %s), %d/%d segments",
		verb, Bytes(s.Done), s.Elapsed.Round(time.Millisecond), rate(s.AvgSpeed), s.SegDone, s.SegTotal)
}

// Reporter prints a Tracker. On a terminal it rewrites one line twice a
// second; otherwise it appends a log line every LogEvery.
type Reporter struct {
	T        *Tracker
	W        io.Writer
	TTY      bool
	LogEvery time.Duration // non-terminal interval; default 5s
}

// Run prints until ctx is done, then ends the live line. It blocks.
func (r *Reporter) Run(ctx context.Context) {
	every := 500 * time.Millisecond
	if !r.TTY {
		every = r.LogEvery
		if every <= 0 {
			every = 5 * time.Second
		}
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			if r.TTY {
				fmt.Fprint(r.W, "\r\x1b[K") // the summary replaces the live line
			}
			return
		case <-tick.C:
			line := Line(r.T.Snapshot())
			if r.TTY {
				fmt.Fprint(r.W, "\r"+line+"\x1b[K")
			} else {
				fmt.Fprintln(r.W, line)
			}
		}
	}
}
