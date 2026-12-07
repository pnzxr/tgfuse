// Package stats carries the numbers `tgfuse stats` shows from a running mount
// to the CLI: the mount writes a small JSON file next to the database a few
// times a second, the CLI reads it. No sockets, nothing to clean up: whether a
// mount is alive is told by its lock (fsops.LockMount), not by this file.
package stats

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/pnzxr/tgfuse/internal/progress"
)

// Bot is one bot's line.
type Bot struct {
	Index    int
	State    string // "ok", "throttled", "dead"
	WaitSec  float64
	Speed    float64 // bytes/s, moving average
	Limit    int     // current in-flight limit
	Max      int
	Inflight int
}

// Snapshot is everything shown, at one moment.
type Snapshot struct {
	Updated time.Time

	MemHits, DiskHits, Misses int64
	MemBytes, DiskBytes       int64
	PinnedBytes               int64
	DiskErrors                int64

	Requests, Hedged, HedgeWins int64 // playback block fetches
	P95Ms                       float64

	PrefetchStarted, PrefetchCancelled int64

	Bots []Bot
}

// Path is the stats file that belongs to the database at dbPath.
func Path(dbPath string) string { return filepath.Join(filepath.Dir(dbPath), "stats.json") }

// Write replaces the file atomically.
func Write(path string, s Snapshot) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func Read(path string) (Snapshot, error) {
	var s Snapshot
	b, err := os.ReadFile(path)
	if err != nil {
		return s, err
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return s, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

// Run writes collect() to path now and then every interval until ctx is done.
func Run(ctx context.Context, path string, every time.Duration, collect func() Snapshot) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		s := collect()
		s.Updated = time.Now()
		Write(path, s) // best effort: a full disk must not hurt the mount
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// HitRate is the share of cache lookups answered without Telegram, or -1 before any.
func (s Snapshot) HitRate() float64 {
	total := s.MemHits + s.DiskHits + s.Misses
	if total == 0 {
		return -1
	}
	return float64(s.MemHits+s.DiskHits) / float64(total)
}

// Format renders the snapshot as text.
func Format(s Snapshot) string {
	var b strings.Builder
	rate := "n/a"
	if r := s.HitRate(); r >= 0 {
		rate = fmt.Sprintf("%.1f%%", r*100)
	}
	fmt.Fprintf(&b, "cache      hits %d (memory %d, disk %d)  misses %d  hit rate %s\n",
		s.MemHits+s.DiskHits, s.MemHits, s.DiskHits, s.Misses, rate)
	fmt.Fprintf(&b, "           memory %s, disk %s (pinned %s)", progress.Bytes(s.MemBytes), progress.Bytes(s.DiskBytes), progress.Bytes(s.PinnedBytes))
	if s.DiskErrors > 0 {
		fmt.Fprintf(&b, ", %d disk write errors", s.DiskErrors)
	}
	fmt.Fprintf(&b, "\nplayback   %d block fetches, %d hedged (%d won)", s.Requests, s.Hedged, s.HedgeWins)
	if s.P95Ms > 0 {
		fmt.Fprintf(&b, ", recent p95 %.0f ms", s.P95Ms)
	}
	fmt.Fprintf(&b, "\nread-ahead %d blocks started, %d cancelled\n", s.PrefetchStarted, s.PrefetchCancelled)
	for i, bt := range s.Bots {
		label := "bots      "
		if i > 0 {
			label = "          "
		}
		state := fmt.Sprintf("%6.1f MB/s", bt.Speed/1e6)
		switch bt.State {
		case "throttled":
			state = fmt.Sprintf("throttled %.0fs", bt.WaitSec)
		case "dead":
			state = "dead"
		}
		fmt.Fprintf(&b, "%s #%d  %-15s  in flight %d, limit %d/%d\n", label, bt.Index, state, bt.Inflight, bt.Limit, bt.Max)
	}
	return b.String()
}
