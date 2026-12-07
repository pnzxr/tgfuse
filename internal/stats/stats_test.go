package stats

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func sample() Snapshot {
	return Snapshot{
		MemHits: 70, DiskHits: 20, Misses: 10, MemBytes: 5 << 20, DiskBytes: 3 << 30, PinnedBytes: 64 << 20,
		Requests: 10, Hedged: 1, HedgeWins: 1, P95Ms: 420, PrefetchStarted: 33, PrefetchCancelled: 2,
		Bots: []Bot{
			{Index: 0, State: "ok", Speed: 12.34e6, Limit: 16, Max: 16, Inflight: 3},
			{Index: 1, State: "throttled", WaitSec: 8, Limit: 8, Max: 16},
			{Index: 2, State: "dead"},
		},
	}
}

func TestWriteReadRoundTrip(t *testing.T) {
	p := filepath.Join(t.TempDir(), "stats.json")
	in := sample()
	in.Updated = time.Now().Truncate(time.Second)
	if err := Write(p, in); err != nil {
		t.Fatal(err)
	}
	out, err := Read(p)
	if err != nil || !out.Updated.Equal(in.Updated) || out.MemHits != 70 || len(out.Bots) != 3 || out.Bots[1].WaitSec != 8 {
		t.Fatalf("%+v %v", out, err)
	}
	if _, err := Read(filepath.Join(t.TempDir(), "none")); err == nil {
		t.Fatal("missing file read")
	}
}

func TestFormatShowsCountersAndPerBotSpeed(t *testing.T) {
	out := Format(sample())
	for _, want := range []string{
		"hits 90 (memory 70, disk 20)", "misses 10", "hit rate 90.0%",
		"pinned 64.0 MiB", "10 block fetches, 1 hedged (1 won)", "p95 420 ms",
		"33 blocks started, 2 cancelled",
		"#0", "12.3 MB/s", "in flight 3, limit 16/16", "throttled 8s", "dead",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
	if !strings.Contains(Format(Snapshot{}), "hit rate n/a") {
		t.Fatal("empty snapshot")
	}
}

func TestRunWritesPeriodicallyAndOnStart(t *testing.T) {
	p := filepath.Join(t.TempDir(), "stats.json")
	ctx, cancel := context.WithCancel(context.Background())
	n := 0
	done := make(chan struct{})
	go func() {
		Run(ctx, p, 5*time.Millisecond, func() Snapshot { n++; return Snapshot{Requests: int64(n)} })
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if s, err := Read(p); err == nil && s.Requests >= 3 && !s.Updated.IsZero() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no updates")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
}
