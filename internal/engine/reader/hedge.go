package reader

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pnzxr/tgfuse/internal/pool"
)

const latRing = 256

// latencies keeps the most recent fetch times for the p95.
type latencies struct {
	mu   sync.Mutex
	buf  [latRing]time.Duration
	n, i int
}

func (l *latencies) add(d time.Duration) {
	l.mu.Lock()
	l.buf[l.i] = d
	l.i = (l.i + 1) % latRing
	l.n = min(l.n+1, latRing)
	l.mu.Unlock()
}

// p95 returns the 95th percentile of the recent samples and how many there are.
func (l *latencies) p95() (time.Duration, int) {
	l.mu.Lock()
	s := append([]time.Duration(nil), l.buf[:l.n]...)
	l.mu.Unlock()
	if len(s) == 0 {
		return 0, 0
	}
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[(len(s)-1)*95/100], len(s)
}

// hedgeAfter is how long a playback fetch may take before a second bot is
// asked: the recent p95, never below HedgeFloor; 0 means "not enough data yet".
func (s *Source) hedgeAfter() time.Duration {
	p95, n := s.lat.p95()
	if n < s.HedgeMinSamples {
		return 0
	}
	return max(p95, s.HedgeFloor)
}

// takeHedge reserves one of the hedges allowed so far: at most
// HedgeMaxPercent percent of all playback fetches (this one included).
func (s *Source) takeHedge() bool {
	for {
		h := s.hedged.Load()
		if (h+1)*100 > s.reqs.Load()*int64(s.HedgeMaxPercent) {
			return false
		}
		if s.hedged.CompareAndSwap(h, h+1) {
			return true
		}
	}
}

type attempt struct {
	buf []byte
	err error
	i   int
	dur time.Duration
}

// fetchHedged fetches a block at playback priority. If the first try is still
// running after the recent p95 and another bot exists, the same range is
// requested from another bot; the first good answer wins and the other
// request is cancelled.
func (s *Source) fetchHedged(ctx context.Context, r blockRef, n int) ([]byte, error) {
	s.reqs.Add(1)
	var (
		results = make(chan attempt, 2)
		cancels [2]context.CancelFunc
		bot0    atomic.Int32
	)
	bot0.Store(-1)
	launch := func(i int, avoid []int) {
		actx, cancel := context.WithCancel(ctx)
		cancels[i] = cancel
		go func() {
			t := time.Now()
			buf, err := s.fetch(actx, r, n, pool.Playback, avoid, func(bot int) error {
				if i == 0 {
					bot0.Store(int32(bot))
				}
				return nil
			})
			results <- attempt{buf, err, i, time.Since(t)}
		}()
	}
	defer func() { // whatever is still running is no longer wanted
		for _, c := range cancels {
			if c != nil {
				c()
			}
		}
	}()

	launch(0, nil)
	active := 1
	var timerC <-chan time.Time
	if d := s.hedgeAfter(); d > 0 && s.pool.Alive() >= 2 {
		t := time.NewTimer(d)
		defer t.Stop()
		timerC = t.C
	}
	hedged := false
	var firstErr error
	for active > 0 {
		select {
		case <-timerC:
			timerC = nil
			// Only worth it if a bot is actually running the first try; if it
			// still waits in the queue another bot would queue it too.
			if bot := int(bot0.Load()); bot >= 0 && s.takeHedge() {
				launch(1, []int{bot})
				active++
				hedged = true
			}
		case a := <-results:
			active--
			if a.err == nil {
				s.lat.add(a.dur)
				if hedged && a.i == 1 {
					s.hedgeWins.Add(1)
				}
				return a.buf, nil // the deferred cancel stops the other request
			}
			if firstErr == nil {
				firstErr = a.err
			}
		}
	}
	return nil, firstErr
}
